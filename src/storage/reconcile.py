import csv
import hashlib
import json
import logging
import tempfile
import uuid

from datetime import datetime, timezone
from pathlib import Path

from src.settings import load_config, get_data_root
from src.ingestion.extract_trips import EXPECTED_COLUMNS
from src.storage.client import get_blob_service_client
from src.storage.blob_store import get_blob, verify_blob


logger = logging.getLogger(__name__)


def count_csv_rows(path):
    """Independently validate CSV schema and count records."""

    with path.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file, strict=True)

        header = next(reader, None)

        if header != list(EXPECTED_COLUMNS):
            raise ValueError("Remote CSV schema mismatch")

        rows = 0

        for row in reader:
            if not row:
                continue

            if len(row) != len(EXPECTED_COLUMNS):
                raise ValueError(
                    "Remote CSV column count mismatch"
                )

            rows += 1

    return rows


def reconcile_month(service, month):
    """Independently reconcile a stored monthly partition."""

    config = load_config()
    root = get_data_root()

    prefix = f"trips/source_month={month}/"

    local_manifest = (
        root
        / config["storage"]["bronze_trips"]
        / f"source_month={month}"
        / "_manifest.json"
    )

    manifest_blob = get_blob(
        service, "bronze", prefix + "_manifest.json"
    )

    local_bytes = local_manifest.read_bytes()
    remote_bytes = manifest_blob.download_blob().readall()

    if remote_bytes != local_bytes:
        raise ValueError("Remote manifest mismatch")

    verify_blob(
        manifest_blob,
        len(local_bytes),
        hashlib.sha256(local_bytes).hexdigest()
    )

    manifest = json.loads(remote_bytes)

    if manifest["source_month"] != month:
        raise ValueError("Remote manifest month mismatch")

    expected_names = {
        prefix + item["filename"]
        for item in manifest["files"]
    }

    expected_names.add(prefix + "_manifest.json")

    container = service.get_container_client("bronze")

    actual_names = {
        item.name
        for item in container.list_blobs(
            name_starts_with=prefix
        )
    }

    if actual_names != expected_names:
        raise ValueError(
            "Remote partition inventory mismatch"
        )

    archive_name = config["historical"][
        "archive_template"
    ].format(month=month)

    local_archive = (
        root
        / config["storage"]["raw_trips"]
        / archive_name
    )

    archive_blob = get_blob(
        service, "raw", f"trips/{archive_name}"
    )

    verify_blob(
        archive_blob,
        local_archive.stat().st_size,
        manifest["source_sha256"]
    )

    total_rows = 0
    results = []

    # Keep only one downloaded CSV on disk at a time.
    with tempfile.TemporaryDirectory(
        prefix="reconcile-",
        dir=root
    ) as directory:

        temporary = Path(directory) / "part.csv"

        for item in manifest["files"]:

            name = item["filename"]

            blob = get_blob(
                service,
                "bronze",
                prefix + name
            )

            properties = blob.get_blob_properties()

            if properties.size != item["size_bytes"]:
                raise ValueError(
                    f"Remote file size mismatch: {name}"
                )

            if (
                properties.metadata.get("sha256")
                != item["sha256"]
            ):
                raise ValueError(
                    f"Remote checksum metadata mismatch: {name}"
                )

            digest = hashlib.sha256()
            bytes_read = 0

            downloader = blob.download_blob(
                max_concurrency=1
            )

            with temporary.open("wb") as file:
                for chunk in downloader.chunks():
                    file.write(chunk)
                    digest.update(chunk)
                    bytes_read += len(chunk)

            if bytes_read != item["size_bytes"]:
                raise ValueError(
                    f"Downloaded size mismatch: {name}"
                )

            if digest.hexdigest() != item["sha256"]:
                raise ValueError(
                    f"Remote checksum mismatch: {name}"
                )

            rows = count_csv_rows(temporary)

            if rows != item["rows"]:
                raise ValueError(
                    f"Remote row count mismatch: {name}"
                )

            total_rows += rows

            results.append({
                "filename": name,
                "expected_rows": item["rows"],
                "actual_rows": rows,
                "size_bytes": bytes_read,
                "status": "PASS"
            })

            temporary.unlink()

            logger.info(
                "PASS | %s | Rows: %s",
                name, f"{rows:,}"
            )

    if total_rows != manifest["total_rows"]:
        raise ValueError(
            "Monthly record reconciliation failed"
        )

    return {
        "source_month": month,
        "expected_rows": manifest["total_rows"],
        "actual_rows": total_rows,
        "validated_files": len(results) + 2,
        "files": results,
        "status": "PASS"
    }


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    logging.getLogger("azure").setLevel(logging.WARNING)

    config = load_config()
    root = get_data_root()

    months = [
        config["historical"]["baseline_month"],
        config["historical"]["incremental_month"]
    ]

    audit_dir = (
        root
        / config["storage"]["audit"]
        / "reconciliation"
    )

    audit_dir.mkdir(parents=True, exist_ok=True)

    run_id = uuid.uuid4().hex

    report = {
        "run_id": run_id,
        "status": "RUNNING",
        "started_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "months": []
    }

    try:
        with get_blob_service_client() as service:

            for month in months:
                result = reconcile_month(service, month)
                report["months"].append(result)

        report["total_records"] = sum(
            item["actual_rows"]
            for item in report["months"]
        )

        report["validated_files"] = sum(
            item["validated_files"]
            for item in report["months"]
        )

        report["status"] = "SUCCESS"

    except (Exception, KeyboardInterrupt) as error:
        report["status"] = "FAILED"
        report["error_type"] = type(error).__name__
        report["error"] = str(error) or type(error).__name__
        raise

    finally:
        report["finished_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        destination = audit_dir / f"{run_id}.json"
        temporary = audit_dir / f"{run_id}.json.tmp"

        temporary.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )

        temporary.replace(destination)

        logger.info(
            "Reconciliation audit: %s", destination
        )

    print("=" * 60)
    print("STORAGE RECONCILIATION SUMMARY")
    print("=" * 60)

    for item in report["months"]:
        print(
            item["source_month"],
            f"Expected: {item['expected_rows']:,}",
            f"Actual: {item['actual_rows']:,}",
            item["status"],
            sep=" | "
        )

    print("Validated files:", report["validated_files"])
    print("TOTAL RECORDS:", f"{report['total_records']:,}")
    print("STORAGE RECONCILIATION: PASSED")


if __name__ == "__main__":
    main()
