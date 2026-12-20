import hashlib
import json
import shutil

from pathlib import Path

from src.settings import load_config, get_data_root


def sha256_file(path):
    """Calculate a SHA-256 checksum using streaming file access."""

    with Path(path).open("rb") as file:

        return hashlib.file_digest(
            file, "sha256"
        ).hexdigest()


def fingerprint(payload):
    """Generate a deterministic configuration fingerprint."""

    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":")
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def parquet_inventory(directory):
    """Inventory published Parquet files."""

    directory = Path(directory)

    files = []

    for path in sorted(directory.rglob("*.parquet")):

        if not path.is_file():
            continue

        files.append({
            "filename": path.relative_to(
                directory
            ).as_posix(),

            "size_bytes": path.stat().st_size,

            "sha256": sha256_file(path)
        })

    if not files:
        raise ValueError("No Parquet files found")

    return files


def verify_inventory(directory, expected):
    """Verify complete Parquet inventory and checksums."""

    actual = parquet_inventory(directory)

    if actual != expected:
        raise ValueError(
            f"Gold inventory mismatch: {directory}"
        )

    return actual


def require_disk_space():
    """Preserve minimum available disk capacity."""

    config = load_config()["gold"]

    free = shutil.disk_usage(
        get_data_root()
    ).free

    minimum = (
        config["min_free_disk_gib"] * 1024 ** 3
    )

    if free < minimum:

        raise RuntimeError(
            "Insufficient disk space for Gold publication"
        )


def write_manifest(path, payload):
    """Write a manifest into an unpublished staging directory."""

    path = Path(path)

    with path.open("x", encoding="utf-8") as file:

        json.dump(
            payload,
            file,
            indent=4,
            sort_keys=True
        )

        file.write("\n")


def read_manifest(path):
    """Read an existing publication manifest."""

    return json.loads(
        Path(path).read_text(encoding="utf-8")
    )
