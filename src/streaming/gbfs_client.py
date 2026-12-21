import hashlib
import json
import logging
import time

from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import (
    Request,
    HTTPRedirectHandler,
    build_opener
)

from src.settings import load_config


logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = {
    408, 429, 500, 502, 503, 504
}


class GBFSError(RuntimeError):
    """Base exception for GBFS ingestion."""


class GBFSValidationError(GBFSError):
    """Raised when a source response violates expectations."""


@dataclass(frozen=True)
class GBFSSnapshot:
    url: str
    document: dict
    payload: bytes
    fetched_at_utc: str
    status_code: int
    size_bytes: int
    sha256: str


def validate_url(url, allowed_hosts):

    parsed = urlparse(url)

    if (
        parsed.scheme != "https"
        or parsed.hostname not in allowed_hosts
        or parsed.username is not None
        or parsed.password is not None
        or parsed.port not in (None, 443)
    ):
        raise GBFSValidationError(
            f"Unapproved GBFS endpoint: {url}"
        )


class SafeRedirectHandler(HTTPRedirectHandler):

    def __init__(self, allowed_hosts):
        self.allowed_hosts = allowed_hosts

    def redirect_request(
        self, req, fp, code, msg, headers, newurl
    ):

        validate_url(newurl, self.allowed_hosts)

        return super().redirect_request(
            req, fp, code, msg, headers, newurl
        )


def reject_non_finite(value):
    raise GBFSValidationError(
        f"Invalid JSON numeric constant: {value}"
    )


class GBFSClient:

    def __init__(self, config=None):

        self.config = (
            config
            if config is not None
            else load_config()["gbfs"]
        )

        self.http = self.config["http"]

        self.allowed_hosts = set(
            self.http["allowed_hosts"]
        )

        self.opener = build_opener(
            SafeRedirectHandler(self.allowed_hosts)
        )

    def validate_document(self, document):

        if not isinstance(document, dict):
            raise GBFSValidationError(
                "GBFS response must be an object"
            )

        if document.get("version") != (
            self.config["expected_version"]
        ):
            raise GBFSValidationError(
                "Unexpected GBFS version"
            )

        for field in ["last_updated", "ttl"]:

            value = document.get(field)

            if type(value) is not int or value < 0:
                raise GBFSValidationError(
                    f"Invalid GBFS field: {field}"
                )

        if document["last_updated"] == 0:
            raise GBFSValidationError(
                "Invalid source update timestamp"
            )

        if not isinstance(document.get("data"), dict):
            raise GBFSValidationError(
                "Missing or invalid GBFS data object"
            )

    def retry_delay(self, attempt, retry_after=None):

        delay = (
            self.http["initial_retry_delay_seconds"]
            * (2 ** (attempt - 1))
        )

        maximum = self.http["max_retry_delay_seconds"]

        if retry_after:

            try:
                requested = int(retry_after)

            except ValueError:
                try:
                    target = parsedate_to_datetime(
                        retry_after
                    )

                    requested = (
                        target - datetime.now(timezone.utc)
                    ).total_seconds()

                except (ValueError, TypeError, OverflowError):
                    requested = 0

            if requested > maximum:
                raise GBFSError(
                    "Server retry delay exceeds retry budget"
                )

            delay = max(delay, requested)

        return min(delay, maximum)

    def fetch_json(self, url):

        validate_url(url, self.allowed_hosts)

        attempts = self.http["max_attempts"]
        limit = self.http["max_response_bytes"]

        request = Request(
            url,
            headers={
                "User-Agent": (
                    "UrbanMobilityIntelligencePlatform/1.0"
                ),
                "Accept": "application/json"
            }
        )

        for attempt in range(1, attempts + 1):

            retry_after = None

            try:

                with self.opener.open(
                    request,
                    timeout=self.config["timeout_seconds"]
                ) as response:

                    payload = response.read(limit + 1)

                    status = response.status

                    final_url = response.geturl()

                    validate_url(
                        final_url,
                        self.allowed_hosts
                    )

                if status != 200:
                    raise GBFSValidationError(
                        f"Unexpected HTTP status: {status}"
                    )

                if len(payload) > limit:
                    raise GBFSValidationError(
                        "GBFS response exceeds size limit"
                    )

                try:
                    document = json.loads(
                        payload,
                        parse_constant=reject_non_finite
                    )

                except (ValueError, UnicodeError) as error:
                    raise GBFSValidationError(
                        "Invalid GBFS JSON response"
                    ) from error

                self.validate_document(document)

                return GBFSSnapshot(
                    url=final_url,
                    document=document,
                    payload=payload,
                    fetched_at_utc=datetime.now(
                        timezone.utc
                    ).isoformat(),
                    status_code=status,
                    size_bytes=len(payload),
                    sha256=hashlib.sha256(
                        payload
                    ).hexdigest()
                )

            except HTTPError as error:

                status = error.code
                retry_after = error.headers.get(
                    "Retry-After"
                ) if error.headers else None

                error.close()

                if (
                    status not in RETRYABLE_STATUS_CODES
                    or attempt == attempts
                ):
                    raise GBFSError(
                        f"GBFS HTTP failure: {status}"
                    ) from error

                logger.warning(
                    "GBFS HTTP %s | Attempt %s/%s",
                    status, attempt, attempts
                )

            except (
                URLError,
                TimeoutError,
                OSError,
                HTTPException
            ) as error:

                if attempt == attempts:
                    raise GBFSError(
                        "GBFS request failed after retries"
                    ) from error

                logger.warning(
                    "GBFS connection failure | Attempt %s/%s",
                    attempt, attempts
                )

            delay = self.retry_delay(
                attempt,
                retry_after
            )

            logger.info(
                "Retrying in %.2f seconds",
                delay
            )

            time.sleep(delay)

        raise GBFSError("GBFS retry attempts exhausted")

    def discover_feeds(self):

        snapshot = self.fetch_json(
            self.config["discovery_url"]
        )

        try:
            entries = snapshot.document["data"][
                self.config["language"]
            ]["feeds"]

        except (KeyError, TypeError) as error:
            raise GBFSValidationError(
                "Invalid GBFS discovery structure"
            ) from error

        if not isinstance(entries, list):
            raise GBFSValidationError(
                "Invalid GBFS feed inventory"
            )

        feeds = {}

        for entry in entries:

            if not isinstance(entry, dict):
                raise GBFSValidationError(
                    "Invalid feed definition object"
                )

            name = entry.get("name")
            url = entry.get("url")

            if (
                not isinstance(name, str)
                or not name.strip()
                or not isinstance(url, str)
                or name in feeds
            ):
                raise GBFSValidationError(
                    "Invalid or duplicate feed definition"
                )

            feeds[name] = url

        for name in [
            "station_information",
            "station_status"
        ]:

            if name not in feeds:
                raise GBFSValidationError(
                    f"Required feed missing: {name}"
                )

            validate_url(
                feeds[name],
                self.allowed_hosts
            )

        return snapshot, feeds

    def fetch_station_feed(self, feed_name, feeds):

        if feed_name not in {
            "station_information",
            "station_status"
        }:
            raise ValueError(
                f"Unsupported station feed: {feed_name}"
            )

        snapshot = self.fetch_json(
            feeds[feed_name]
        )

        stations = snapshot.document["data"].get(
            "stations"
        )

        if not isinstance(stations, list) or not stations:
            raise GBFSValidationError(
                "Missing or empty station inventory"
            )

        return snapshot
