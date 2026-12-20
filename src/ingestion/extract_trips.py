import argparse
import csv
import hashlib
import json
import logging
import shutil
import tempfile

from datetime import datetime, timezone
from pathlib import Path
from zipfile import ZipFile

from src.settings import load_config, get_data_root
from src.ingestion.download_trips import validate_month


logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "ride_id",
    "rideable_type",
    "started_at",
    "ended_at",
    "start_station_name",
    "start_station_id",
    "end_station_name",
    "end_station_id",
    "start_lat",
    "start_lng",
    "end_lat",
    "end_lng",
    "member_casual"
]


def sha256_file(path):
    """Calculate a file checksum."""
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def profile_csv(path):
    """Validate CSV schema and count records."""
    with path.open(
        encoding="utf-8-sig", newline=""
    ) as file:

        reader = csv.reader(file, strict=True)
        columns = next(reader, None)

        if columns != EXPECTED_COLUMNS:
            raise ValueError(f"Schema mismatch: {path.name}")

        count = 0

        for row in reader:
            if not row:
                continue

            if len(row) != len(EXPECTED_COLUMNS):
                raise ValueError(
                    f"Invalid column count in {path.name}, "
                    f"line {reader.line_num}"
                )

            count += 1

    return count


def extract_archive(month):
    """Extract validated CSV files into a Bronze partition."""
    validate_month(month)

    config = load_config()
    root = get_data_root()

    filename = config["historical"]["archive_template"].format(
        month=month
    )

    source = root / config["storage"]["raw_trips"] / filename
    bronze = root / config["storage"]["bronze_trips"]
    destination = bronze / f"source_month={month}"

    bronze.mkdir(parents=True, exist_ok=True)

    if not source.is_file():
        raise FileNotFoundError(f"Archive not found: {source}")

    source_checksum = sha256_file(source)

    if destination.exists():
        manifest = json.loads(
            (destination / "_manifest.json").read_text(
                encoding="utf-8"
            )
        )

        if manifest["source_sha256"] != source_checksum:
            raise ValueError("Source archive has changed")

        expected_files = {
            item["filename"]: item["sha256"]
            for item in manifest["files"]
        }

        actual_files = {
            file.name: sha256_file(file)
            for file in destination.glob("*.csv")
        }

        if actual_files != expected_files:
            raise ValueError("Existing Bronze files have changed")

        logger.info("Existing Bronze partition is valid")
        logger.info("Skipping repeated extraction")
        logger.info("Total records: %s", manifest["total_rows"])

        return destination

    manifest = {
        "source_month": month,
        "source_archive": filename,
        "source_sha256": source_checksum,
        "ingested_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "files": [],
        "total_rows": 0
    }

    with tempfile.TemporaryDirectory(
        prefix=".extract-", dir=bronze
    ) as temp_dir:

        staging = Path(temp_dir) / "payload"
        staging.mkdir()

        with ZipFile(source) as archive:
            members = [
                item for item in archive.infolist()
                if item.filename.lower().endswith(".csv")
                and not item.is_dir()
            ]

            if not members:
                raise ValueError("No CSV files found")

            required_bytes = sum(
                item.file_size for item in members
            )

            if shutil.disk_usage(bronze).free < (
                required_bytes + 1024 ** 3
            ):
                raise OSError("Insufficient free disk space")

            for member in members:
                name = member.filename

                if "/" in name or "\\" in name:
                    raise ValueError(
                        f"Unexpected archive path: {name}"
                    )

                target = staging / name

                if target.exists():
                    raise ValueError(f"Duplicate file: {name}")

                with archive.open(member) as raw:
                    with target.open("wb") as output:
                        shutil.copyfileobj(
                            raw, output, length=1024 * 1024
                        )

                row_count = profile_csv(target)

                manifest["files"].append({
                    "filename": name,
                    "rows": row_count,
                    "size_bytes": target.stat().st_size,
                    "sha256": sha256_file(target)
                })

                manifest["total_rows"] += row_count

                logger.info(
                    "Validated %s | Rows: %s",
                    name, f"{row_count:,}"
                )

        (staging / "_manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n",
            encoding="utf-8"
        )

        staging.rename(destination)

    logger.info("Bronze ingestion completed")
    logger.info("Total records: %s", f"{manifest['total_rows']:,}")
    logger.info("Destination: %s", destination)

    return destination


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    config = load_config()

    parser = argparse.ArgumentParser(
        description="Extract historical trips into Bronze"
    )

    parser.add_argument(
        "--month",
        default=config["historical"]["baseline_month"]
    )

    args = parser.parse_args()

    extract_archive(args.month)


if __name__ == "__main__":
    main()
