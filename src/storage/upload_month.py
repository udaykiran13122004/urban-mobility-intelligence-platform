import argparse
import json
import logging
import shutil
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from src.settings import load_config, get_data_root
from src.ingestion.download_trips import validate_month
from src.storage.client import get_blob_service_client
from src.storage.blob_store import upload_file, sha256_file


logger = logging.getLogger(__name__)


def build_inventory(month):
    """Validate and prepare monthly source files."""

    validate_month(month)

    config = load_config()
    root = get_data_root()

    archive_name = config["historical"][
        "archive_template"
    ].format(month=month)

    archive = (
        root
        / config["storage"]["raw_trips"]
        / archive_name
    )

    partition = (
        root
        / config["storage"]["bronze_trips"]
        / f"source_month={month}"
    )

    manifest_path = partition / "_manifest.json"

    manifest = json.loads(
        manifest_path.read_text(encoding="utf-8")
    )

    if manifest["source_month"] != month:
        raise ValueError("Manifest month mismatch")

    if not manifest["files"]:
        raise ValueError("Manifest contains no files")

    total_rows = sum(
        item["rows"] for item in manifest["files"]
    )

    if total_rows != manifest["total_rows"]:
        raise ValueError("Manifest record count mismatch")

    if sha256_file(archive) != manifest["source_sha256"]:
        raise ValueError("Source archive checksum mismatch")

    inventory = [
        (
            "raw",
            f"trips/{archive_name}",
            archive
        )
    ]

    seen = set()

    for item in manifest["files"]:
        name = item["filename"]

        if (
            Path(name).name != name
            or "\\" in name
            or not name.lower().endswith(".csv")
            or name in seen
        ):
            raise ValueError("Invalid manifest filename")

        seen.add(name)

        path = partition / name

        if path.stat().st_size != item["size_bytes"]:
            raise ValueError(
                f"Local file size mismatch: {name}"
            )

        if sha256_file(path) != item["sha256"]:
            raise ValueError(
                f"Local checksum mismatch: {name}"
            )

        inventory.append(
            (
                "bronze",
                f"trips/source_month={month}/{name}",
                path
            )
        )

    actual_csvs = {
        path.name for path in partition.glob("*.csv")
    }

    if actual_csvs != seen:
        raise ValueError("Bronze CSV inventory mismatch")

    # Publish the manifest only after the data files.
    inventory.append(
        (
            "bronze",
            f"trips/source_month={month}/_manifest.json",
            manifest_path
        )
    )

    return inventory, total_rows


def upload_month(month):
    """Transfer a validated monthly dataset."""

    config = load_config()
    root = get_data_root()

    run_id = uuid.uuid4().hex

    audit_dir = (
        root / config["storage"]["audit"] / "storage"
    )

    audit_dir.mkdir(parents=True, exist_ok=True)

    audit = {
        "run_id": run_id,
        "source_month": month,
        "storage_mode": config["blob_storage"]["mode"],
        "started_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": "RUNNING",
        "files": []
    }

    started = time.monotonic()

    try:
        inventory, total_rows = build_inventory(month)

        required_bytes = sum(
            path.stat().st_size
            for _, _, path in inventory
        )

        # Conservative storage check, including a 1 GiB reserve.
        if shutil.disk_usage(root).free < required_bytes + 1024**3:
            raise RuntimeError(
                "Insufficient disk space for monthly transfer"
            )

        with get_blob_service_client() as service:

            for container, blob_name, path in inventory:

                result = upload_file(
                    service,
                    container,
                    blob_name,
                    path
                )

                audit["files"].append(result)

        audit["metrics"] = {
            "manifest_records": total_rows,
            "validated_files": len(audit["files"]),
            "uploaded_files": sum(
                item["status"] == "UPLOADED"
                for item in audit["files"]
            ),
            "skipped_files": sum(
                item["status"] == "SKIPPED"
                for item in audit["files"]
            ),
            "validated_bytes": sum(
                item["size_bytes"]
                for item in audit["files"]
            )
        }

        audit["status"] = "SUCCESS"

    except (Exception, KeyboardInterrupt) as error:
        audit["status"] = "FAILED"
        audit["error_type"] = type(error).__name__
        audit["error"] = str(error) or type(error).__name__

        raise

    finally:
        audit["finished_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        audit["duration_seconds"] = round(
            time.monotonic() - started, 2
        )

        audit_path = audit_dir / f"{run_id}.json"
        temporary = audit_dir / f"{run_id}.json.tmp"

        temporary.write_text(
            json.dumps(audit, indent=4),
            encoding="utf-8"
        )

        temporary.replace(audit_path)

        logger.info("Transfer status: %s", audit["status"])
        logger.info("Audit saved: %s", audit_path)

    print("=" * 60)
    print("MONTHLY STORAGE TRANSFER SUMMARY")
    print("=" * 60)
    print(json.dumps(audit["metrics"], indent=4))
    print("MONTHLY STORAGE TRANSFER: PASSED")

    return audit


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    logging.getLogger("azure").setLevel(logging.WARNING)

    parser = argparse.ArgumentParser(
        description="Transfer historical data to Blob Storage"
    )

    parser.add_argument("--month", required=True)

    args = parser.parse_args()

    upload_month(args.month)


if __name__ == "__main__":
    main()
