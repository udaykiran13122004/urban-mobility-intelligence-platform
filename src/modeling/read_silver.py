import hashlib
import json

from pathlib import Path

from src.settings import load_config, get_data_root
from src.ingestion.download_trips import validate_month


def get_silver_inventory(month):
    """Validate a published monthly Silver partition."""

    validate_month(month)

    config = load_config()

    partition = (
        get_data_root()
        / config["storage"]["silver_trips"]
        / f"source_month={month}"
    )

    manifest_path = partition / "_manifest.json"

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    if manifest["source_month"] != month:
        raise ValueError("Silver manifest month mismatch")

    if manifest.get("pipeline_version") != "silver-v1":
        raise ValueError("Unexpected Silver pipeline version")

    if (
        "publication_status" in manifest
        and manifest["publication_status"] != "PUBLISHED"
    ):
        raise ValueError("Silver partition is not published")

    if (
        manifest["accepted_records"]
        + manifest["rejected_records"]
        != manifest["source_records"]
    ):
        raise ValueError("Silver record reconciliation failed")

    if (
        manifest["clean_records"]
        + manifest["warning_records"]
        != manifest["accepted_records"]
    ):
        raise ValueError("Silver quality count mismatch")

    paths = []
    filenames = set()

    for entry in manifest["files"]:

        filename = entry["filename"]

        if not filename.startswith("accepted/"):
            continue

        name = filename.removeprefix("accepted/")

        if (
            Path(name).name != name
            or "\\" in name
            or not name.endswith(".parquet")
            or name in filenames
        ):
            raise ValueError(
                f"Invalid Silver filename: {filename}"
            )

        path = partition / "accepted" / name

        if not path.is_file():
            raise FileNotFoundError(path)

        if path.stat().st_size != entry["size_bytes"]:
            raise ValueError(
                f"Silver file size mismatch: {name}"
            )

        with path.open("rb") as file:

            checksum = hashlib.file_digest(
                file, "sha256"
            ).hexdigest()

        if checksum != entry["sha256"]:
            raise ValueError(
                f"Silver checksum mismatch: {name}"
            )

        filenames.add(name)
        paths.append(str(path))

    if not paths:
        raise ValueError("No accepted Parquet files found")

    actual_files = {
        path.name
        for path in (partition / "accepted").glob("*.parquet")
    }

    if actual_files != filenames:
        raise ValueError("Silver inventory mismatch")

    return sorted(paths), manifest


def read_silver_trips(spark, month):
    """Read validated accepted Silver trip records."""

    paths, manifest = get_silver_inventory(month)

    df = spark.read.parquet(*paths)

    return df, manifest
