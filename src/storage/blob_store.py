import hashlib
import logging

from pathlib import Path

from azure.core.exceptions import (
    ResourceNotFoundError,
    ResourceExistsError
)

from src.settings import load_config


logger = logging.getLogger(__name__)


class BlobIntegrityError(RuntimeError):
    """Raised when stored content fails integrity validation."""


def get_blob(service, container, blob_name):
    """Return a client for an approved storage container."""

    allowed = load_config()["blob_storage"]["containers"]

    if container not in allowed:
        raise ValueError(
            f"Unknown storage container: {container}"
        )

    parts = blob_name.split("/")

    if (
        not blob_name
        or "\\" in blob_name
        or any(part in ("", ".", "..") for part in parts)
    ):
        raise ValueError("Invalid blob name")

    return service.get_blob_client(
        container=container,
        blob=blob_name
    )


def sha256_file(path):
    """Calculate a file checksum without loading it into RAM."""

    with Path(path).open("rb") as file:
        return hashlib.file_digest(
            file, "sha256"
        ).hexdigest()


def verify_blob(blob, expected_size, expected_hash):
    """Validate stored metadata and actual blob content."""

    properties = blob.get_blob_properties()

    if properties.size != expected_size:
        raise BlobIntegrityError(
            f"Blob size mismatch: {blob.blob_name}"
        )

    if properties.metadata.get("sha256") != expected_hash:
        raise BlobIntegrityError(
            f"Blob checksum metadata mismatch: {blob.blob_name}"
        )

    digest = hashlib.sha256()
    bytes_read = 0

    downloader = blob.download_blob(max_concurrency=1)

    for chunk in downloader.chunks():
        digest.update(chunk)
        bytes_read += len(chunk)

    actual_hash = digest.hexdigest()

    if bytes_read != expected_size:
        raise BlobIntegrityError(
            "Downloaded byte count mismatch"
        )

    if actual_hash != expected_hash:
        raise BlobIntegrityError(
            "Downloaded content checksum mismatch"
        )

    return {
        "size_bytes": bytes_read,
        "sha256": actual_hash
    }


def upload_file(service, container, blob_name, local_path):
    """Upload an immutable file or validate an existing copy."""

    path = Path(local_path)

    if not path.is_file():
        raise FileNotFoundError(path)

    size = path.stat().st_size
    checksum = sha256_file(path)

    blob = get_blob(service, container, blob_name)

    try:
        blob.get_blob_properties()
        status = "SKIPPED"

    except ResourceNotFoundError:

        try:
            with path.open("rb") as file:
                blob.upload_blob(
                    file,
                    length=size,
                    blob_type="BlockBlob",
                    overwrite=False,
                    metadata={"sha256": checksum},
                    max_concurrency=1
                )

            status = "UPLOADED"

        except ResourceExistsError:
            status = "SKIPPED"

    metrics = verify_blob(blob, size, checksum)

    logger.info(
        "%s | %s/%s | Bytes: %s",
        status,
        container,
        blob_name,
        size
    )

    return {
        "container": container,
        "blob_name": blob_name,
        "status": status,
        **metrics
    }
