import argparse
import hashlib
import json
import logging
import shutil
import uuid

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root
from src.processing.spark_session import get_spark_session
from src.processing.read_bronze import (
    get_bronze_inventory,
    read_bronze_trips
)
from src.processing.clean_trips import clean_trips
from src.processing.deduplicate_trips import resolve_duplicate_trips


logger = logging.getLogger(__name__)

PIPELINE_VERSION = "silver-v1"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path):
    with Path(path).open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def parquet_inventory(directory):
    """Collect persisted Parquet file checksums."""

    files = []

    for path in sorted(directory.rglob("*.parquet")):
        files.append({
            "filename": path.relative_to(directory).as_posix(),
            "size_bytes": path.stat().st_size,
            "sha256": sha256_file(path)
        })

    if not files:
        raise ValueError("No Parquet output files found")

    return files


def validate_source(month):
    paths, expected_rows = get_bronze_inventory(month)

    manifest_path = Path(paths[0]).parent / "_manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    for entry in manifest["files"]:
        path = manifest_path.parent / entry["filename"]

        if sha256_file(path) != entry["sha256"]:
            raise ValueError(
                f"Bronze source checksum mismatch: {path.name}"
            )

    return expected_rows, sha256_file(manifest_path)


def validate_existing(directory, month, expected_rows, source_hash):
    """Validate an existing immutable Silver publication."""

    manifest = json.loads(
        (directory / "_manifest.json").read_text(encoding="utf-8")
    )

    if manifest["pipeline_version"] != PIPELINE_VERSION:
        raise ValueError("Silver pipeline version mismatch")

    if manifest["source_month"] != month:
        raise ValueError("Silver source month mismatch")

    if manifest["source_manifest_sha256"] != source_hash:
        raise ValueError("Silver source fingerprint mismatch")

    if manifest["source_records"] != expected_rows:
        raise ValueError("Silver source record count mismatch")

    if (
        manifest["accepted_records"] + manifest["rejected_records"]
        != expected_rows
    ):
        raise ValueError("Silver manifest reconciliation failed")

    if parquet_inventory(directory) != manifest["files"]:
        raise ValueError("Silver file integrity validation failed")

    return manifest


def write_parquet(df, destination):
    (
        df.write
        .mode("errorifexists")
        .option("compression", "snappy")
        .option("maxRecordsPerFile", "500000")
        .parquet(str(destination))
    )


def check_cross_month_ids(spark, accepted, silver_root):
    """Block publication if accepted IDs already exist in Silver."""

    for previous in sorted(silver_root.glob("source_month=*")):

        manifest_path = previous / "_manifest.json"

        if not manifest_path.is_file():
            raise ValueError(f"Incomplete Silver partition: {previous}")

        manifest = json.loads(
            manifest_path.read_text(encoding="utf-8")
        )

        if parquet_inventory(previous) != manifest["files"]:
            raise ValueError(
                f"Existing Silver integrity mismatch: {previous}"
            )

        existing_ids = (
            spark.read.parquet(str(previous / "accepted"))
            .select("ride_id")
        )

        overlap = (
            accepted.select("ride_id")
            .join(existing_ids, "ride_id", "left_semi")
            .limit(1)
            .count()
        )

        if overlap:
            raise ValueError(
                f"Cross-month ride ID collision: {previous.name}"
            )


def publish_month(spark, month, run_id):

    config = load_config()
    root = get_data_root()

    silver_root = root / config["storage"]["silver_trips"]
    silver_root.mkdir(parents=True, exist_ok=True)

    destination = silver_root / f"source_month={month}"

    expected_rows, source_hash = validate_source(month)

    if destination.exists():
        manifest = validate_existing(
            destination, month, expected_rows, source_hash
        )

        logger.info("Existing Silver partition validated")

        return {
            **manifest,
            "publication_status": "SKIPPED"
        }

    if shutil.disk_usage(root).free < 5 * 1024**3:
        raise RuntimeError("Insufficient free disk space for staging")

    spark.conf.set("spark.sql.shuffle.partitions", "64")
    spark.conf.set(
        "spark.sql.adaptive.coalescePartitions.enabled",
        "false"
    )

    work = root / "work" / "silver" / run_id
    work.mkdir(parents=True, exist_ok=False)

    classified_path = work / "classified"
    publication = work / "publication"
    publication.mkdir()

    try:
        bronze, _ = read_bronze_trips(spark, month)

        logger.info("Creating classified Parquet staging")
        write_parquet(clean_trips(bronze), classified_path)

        classified = spark.read.parquet(str(classified_path))

        if classified.count() != expected_rows:
            raise ValueError("Classified staging count mismatch")

        logger.info("Resolving duplicate ride IDs")
        resolved = resolve_duplicate_trips(classified)

        accepted = resolved.filter(
            F.col("quality_status") != "REJECTED"
        )

        rejected = resolved.filter(
            F.col("quality_status") == "REJECTED"
        )

        logger.info("Checking cross-month ride IDs")
        check_cross_month_ids(spark, accepted, silver_root)

        logger.info("Writing accepted Silver records")
        write_parquet(
            accepted.drop("raw_record"),
            publication / "accepted"
        )

        logger.info("Writing rejected records")
        write_parquet(rejected, publication / "rejected")

        accepted_output = spark.read.parquet(
            str(publication / "accepted")
        )

        rejected_output = spark.read.parquet(
            str(publication / "rejected")
        )

        metrics = accepted_output.agg(
            F.count("*").alias("accepted_records"),

            F.count_if(
                F.col("quality_status") == "ACCEPTED"
            ).alias("clean_records"),

            F.count_if(
                F.col("quality_status") == "ACCEPTED_WITH_WARNINGS"
            ).alias("warning_records"),

            F.count_if(
                F.col("duration_status") == "AMBIGUOUS_TIMESTAMP"
            ).alias("ambiguous_duration_records")
        ).first().asDict()

        rejected_metrics = rejected_output.agg(
            F.count("*").alias("rejected_records"),
            F.count_if(
                F.col("quality_status") == "REJECTED"
            ).alias("classified_rejections")
        ).first().asDict()

        metrics["rejected_records"] = (
            rejected_metrics["rejected_records"]
        )

        if (
            metrics["accepted_records"]
            != metrics["clean_records"] + metrics["warning_records"]
        ):
            raise ValueError("Invalid accepted classification")

        if (
            metrics["rejected_records"]
            != rejected_metrics["classified_rejections"]
        ):
            raise ValueError("Invalid rejected classification")

        if (
            metrics["accepted_records"] + metrics["rejected_records"]
            != expected_rows
        ):
            raise ValueError("Final Silver reconciliation failed")

        manifest = {
            "pipeline_version": PIPELINE_VERSION,
            "source_month": month,
            "source_manifest_sha256": source_hash,
            "source_records": expected_rows,
            **metrics,
            "record_count_difference": 0,
            "published_at_utc": utc_now(),
            "files": parquet_inventory(publication)
        }

        (publication / "_manifest.json").write_text(
            json.dumps(manifest, indent=4),
            encoding="utf-8"
        )

        if destination.exists():
            raise FileExistsError(destination)

        # Publish accepted and rejected outputs together.
        publication.rename(destination)

        logger.info("Silver publication completed: %s", destination)

        return {
            **manifest,
            "publication_status": "PUBLISHED"
        }

    finally:
        shutil.rmtree(work, ignore_errors=True)


def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    run_id = uuid.uuid4().hex

    audit = {
        "run_id": run_id,
        "pipeline": "bronze_to_silver",
        "source_month": args.month,
        "started_at_utc": utc_now()
    }

    config = load_config()

    audit_dir = (
        get_data_root()
        / config["storage"]["audit"]
        / "silver"
    )

    audit_dir.mkdir(parents=True, exist_ok=True)

    spark = None

    try:
        spark = get_spark_session("BronzeToSilver")

        result = publish_month(spark, args.month, run_id)

        audit["status"] = "SUCCESS"
        audit["result"] = result

        print("=" * 60)
        print(json.dumps(result, indent=4))
        print("SILVER PIPELINE: PASSED")
        print("=" * 60)

    except BaseException as error:
        audit["status"] = "FAILED"
        audit["error_type"] = type(error).__name__
        audit["error"] = str(error)
        raise

    finally:
        audit["finished_at_utc"] = utc_now()

        audit_path = audit_dir / f"{run_id}.json"

        audit_path.write_text(
            json.dumps(audit, indent=4),
            encoding="utf-8"
        )

        print("Silver audit:", audit_path)

        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()
