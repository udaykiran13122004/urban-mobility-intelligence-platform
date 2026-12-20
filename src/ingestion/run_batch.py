import argparse
import json
import logging
import time
import uuid
from datetime import datetime, timezone

from src.settings import load_config, get_data_root
from src.ingestion.download_trips import download_archive
from src.ingestion.extract_trips import extract_archive


logger = logging.getLogger(__name__)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def execute_stage(audit, name, function, *args):
    """Execute and record an individual pipeline stage."""

    stage = {
        "stage": name,
        "started_at_utc": utc_now(),
        "status": "RUNNING"
    }

    audit["stages"].append(stage)
    started = time.monotonic()

    try:
        logger.info("Starting stage: %s", name)

        result = function(*args)

        stage["status"] = "SUCCESS"

        logger.info("Completed stage: %s", name)

        return result

    except (Exception, KeyboardInterrupt) as error:
        stage["status"] = "FAILED"
        stage["error"] = str(error)
        stage["error_type"] = type(error).__name__

        raise

    finally:
        stage["finished_at_utc"] = utc_now()
        stage["duration_seconds"] = round(
            time.monotonic() - started, 2
        )


def read_manifest(month):
    """Read and reconcile Bronze ingestion metadata."""

    config = load_config()

    path = (
        get_data_root()
        / config["storage"]["bronze_trips"]
        / f"source_month={month}"
        / "_manifest.json"
    )

    with path.open() as file:
        manifest = json.load(file)

    total_rows = sum(
        item["rows"] for item in manifest["files"]
    )

    if manifest["source_month"] != month:
        raise ValueError("Manifest source month mismatch")

    if total_rows != manifest["total_rows"]:
        raise ValueError("Manifest record count mismatch")

    if not manifest["files"]:
        raise ValueError("Manifest contains no files")

    return {
        "total_records": total_rows,
        "csv_files": len(manifest["files"]),
        "manifest_path": str(path)
    }


def run_batch(month):
    """Execute the historical batch ingestion pipeline."""

    config = load_config()

    run_id = uuid.uuid4().hex

    audit_dir = (
        get_data_root()
        / config["storage"]["audit"]
        / "batch"
    )

    audit_dir.mkdir(parents=True, exist_ok=True)

    audit = {
        "run_id": run_id,
        "pipeline": "historical_trip_ingestion",
        "source_month": month,
        "started_at_utc": utc_now(),
        "status": "RUNNING",
        "stages": []
    }

    started = time.monotonic()

    logger.info("Pipeline run ID: %s", run_id)
    logger.info("Source month: %s", month)

    try:
        execute_stage(
            audit,
            "download",
            download_archive,
            month
        )

        execute_stage(
            audit,
            "bronze_ingestion",
            extract_archive,
            month
        )

        audit["metrics"] = execute_stage(
            audit,
            "manifest_validation",
            read_manifest,
            month
        )

        audit["status"] = "SUCCESS"

    except (Exception, KeyboardInterrupt) as error:
        audit["status"] = "FAILED"
        audit["error"] = str(error)
        audit["error_type"] = type(error).__name__

        raise

    finally:
        audit["finished_at_utc"] = utc_now()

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

        logger.info("Pipeline status: %s", audit["status"])
        logger.info("Audit saved: %s", audit_path)

    logger.info(
        "Total Bronze records: %s",
        audit["metrics"]["total_records"]
    )

    return audit


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    config = load_config()

    parser = argparse.ArgumentParser(
        description="Execute historical batch ingestion"
    )

    parser.add_argument(
        "--month",
        default=config["historical"]["baseline_month"]
    )

    args = parser.parse_args()

    run_batch(args.month)


if __name__ == "__main__":
    main()
