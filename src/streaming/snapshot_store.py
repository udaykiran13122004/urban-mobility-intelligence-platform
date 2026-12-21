import gzip
import hashlib
import json
import os
import shutil
import tempfile

from datetime import datetime, timezone
from pathlib import Path

from src.settings import load_config, get_data_root
from src.streaming.gbfs_client import GBFSSnapshot


ALLOWED_FEEDS = {
    "discovery",
    "station_information",
    "station_status"
}


class SnapshotIntegrityError(RuntimeError):
    """Raised when an archived snapshot is inconsistent."""


def write_synced(path, payload):

    with Path(path).open("xb") as file:

        file.write(payload)
        file.flush()

        os.fsync(file.fileno())


def load_snapshot(directory):

    directory = Path(directory)

    manifest = json.loads(
        (directory / "_manifest.json").read_text(
            encoding="utf-8"
        )
    )

    if manifest["format_version"] != "1.0":
        raise SnapshotIntegrityError(
            "Unknown snapshot format"
        )

    if manifest["feed_name"] not in ALLOWED_FEEDS:
        raise SnapshotIntegrityError(
            "Unknown archived feed"
        )

    limit = load_config()["gbfs"]["http"][
        "max_response_bytes"
    ]

    payload_path = directory / "payload.json.gz"

    if payload_path.stat().st_size != (
        manifest["compressed_size_bytes"]
    ):
        raise SnapshotIntegrityError(
            "Compressed payload size mismatch"
        )

    with gzip.open(payload_path, "rb") as file:

        payload = file.read(limit + 1)

    if len(payload) > limit:
        raise SnapshotIntegrityError(
            "Archived payload exceeds size limit"
        )

    checksum = hashlib.sha256(payload).hexdigest()

    if checksum != manifest["sha256"]:
        raise SnapshotIntegrityError(
            "Archived payload checksum mismatch"
        )

    if len(payload) != manifest["size_bytes"]:
        raise SnapshotIntegrityError(
            "Archived payload size mismatch"
        )

    document = json.loads(payload)

    for field in ["version", "last_updated", "ttl"]:

        if document[field] != manifest[field]:
            raise SnapshotIntegrityError(
                f"Snapshot metadata mismatch: {field}"
            )

    expected_identity = (
        f"{document['last_updated']}-{checksum}"
    )

    if directory.name != (
        f"snapshot={expected_identity}"
    ):
        raise SnapshotIntegrityError(
            "Snapshot directory identity mismatch"
        )

    return GBFSSnapshot(
        url=manifest["url"],
        document=document,
        payload=payload,
        fetched_at_utc=manifest["fetched_at_utc"],
        status_code=manifest["status_code"],
        size_bytes=len(payload),
        sha256=checksum
    )


def archive_snapshot(snapshot, feed_name):

    if feed_name not in ALLOWED_FEEDS:
        raise ValueError("Unsupported snapshot feed")

    config = load_config()["gbfs"]["archive"]

    checksum = hashlib.sha256(
        snapshot.payload
    ).hexdigest()

    if (
        checksum != snapshot.sha256
        or len(snapshot.payload) != snapshot.size_bytes
        or json.loads(snapshot.payload) != snapshot.document
        or snapshot.status_code != 200
    ):
        raise SnapshotIntegrityError(
            "Source snapshot integrity validation failed"
        )

    if snapshot.size_bytes > load_config()["gbfs"][
        "http"
    ]["max_response_bytes"]:
        raise SnapshotIntegrityError(
            "Source snapshot exceeds size limit"
        )

    timestamp = snapshot.document["last_updated"]

    source_date = datetime.fromtimestamp(
        timestamp, timezone.utc
    ).date().isoformat()

    root = get_data_root() / config["directory"]

    parent = (
        root
        / f"feed={feed_name}"
        / f"source_date={source_date}"
    )

    destination = (
        parent
        / f"snapshot={timestamp}-{checksum}"
    )

    parent.mkdir(parents=True, exist_ok=True)

    if destination.exists():

        existing = load_snapshot(destination)

        if existing.payload != snapshot.payload:
            raise SnapshotIntegrityError(
                "Existing snapshot differs from source"
            )

        return {
            "status": "SKIPPED",
            "directory": str(destination),
            "sha256": checksum
        }

    free_bytes = shutil.disk_usage(root).free

    minimum = (
        config["min_free_disk_gib"]
        * 1024 ** 3
    )

    if free_bytes < minimum:
        raise RuntimeError(
            "Insufficient free disk space for GBFS archive"
        )

    compressed = gzip.compress(
        snapshot.payload,
        compresslevel=config["compression_level"],
        mtime=0
    )

    manifest = {
        "format_version": "1.0",
        "feed_name": feed_name,
        "url": snapshot.url,
        "version": snapshot.document["version"],
        "last_updated": timestamp,
        "ttl": snapshot.document["ttl"],
        "fetched_at_utc": snapshot.fetched_at_utc,
        "status_code": snapshot.status_code,
        "size_bytes": snapshot.size_bytes,
        "compressed_size_bytes": len(compressed),
        "sha256": checksum
    }

    staging = Path(
        tempfile.mkdtemp(
            prefix=".staging-",
            dir=parent
        )
    )

    try:

        write_synced(
            staging / "payload.json.gz",
            compressed
        )

        write_synced(
            staging / "_manifest.json",
            json.dumps(
                manifest,
                indent=4,
                allow_nan=False
            ).encode("utf-8")
        )

        # Publish both files together through a directory rename.
        staging.rename(destination)

    finally:

        if staging.exists():
            shutil.rmtree(staging)

    persisted = load_snapshot(destination)

    if persisted.payload != snapshot.payload:
        raise SnapshotIntegrityError(
            "Persisted snapshot validation failed"
        )

    return {
        "status": "ARCHIVED",
        "directory": str(destination),
        "sha256": checksum,
        "original_bytes": snapshot.size_bytes,
        "compressed_bytes": len(compressed)
    }
