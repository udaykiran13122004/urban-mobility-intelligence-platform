import csv
import io
import json
import os
import tempfile
import unittest

from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile, BadZipFile

from src.ingestion.download_trips import (
    validate_month,
    validate_archive,
    download_archive
)

from src.ingestion.extract_trips import extract_archive
from src.ingestion.run_batch import run_batch


COLUMNS = [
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

SAMPLE_ROW = [
    "TEST001",
    "classic_bike",
    "2026-10-01 08:00:00",
    "2026-10-01 08:15:00",
    "Test Station A",
    "1001.01",
    "Test Station B",
    "1002.01",
    "40.75",
    "-73.98",
    "40.76",
    "-73.97",
    "member"
]


class BatchIngestionTests(unittest.TestCase):

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)

        environment = patch.dict(
            os.environ,
            {"MOBILITY_DATA_ROOT": str(self.root)}
        )

        environment.start()
        self.addCleanup(environment.stop)

        network = patch(
            "src.ingestion.download_trips.urlopen",
            side_effect=AssertionError(
                "Unexpected network request during test"
            )
        )

        self.network = network.start()
        self.addCleanup(network.stop)

        self.raw = self.root / "raw" / "trips"
        self.raw.mkdir(parents=True)

        self.bronze = (
            self.root / "bronze" / "trips"
            / "source_month=202610"
        )

    def create_archive(self, valid_schema=True):
        path = self.raw / "202610-citibike-tripdata.zip"

        buffer = io.StringIO()
        writer = csv.writer(buffer)

        if valid_schema:
            writer.writerow(COLUMNS)
            writer.writerow(SAMPLE_ROW)
        else:
            writer.writerow(["invalid_column"])
            writer.writerow(["invalid_value"])

        with ZipFile(path, "w") as archive:
            archive.writestr(
                "202610-citibike-tripdata-part1.csv",
                buffer.getvalue()
            )

        return path

    def test_valid_month(self):
        validate_month("202610")
        validate_month("202611")

    def test_invalid_month(self):
        for month in ["202613", "202600", "2026-10", "20261"]:
            with self.subTest(month=month):
                with self.assertRaises(ValueError):
                    validate_month(month)

    def test_valid_archive(self):
        path = self.create_archive()
        self.assertEqual(validate_archive(path), 1)

    def test_invalid_zip(self):
        path = self.raw / "invalid.zip"
        path.write_bytes(b"not a valid zip archive")

        with self.assertRaises(BadZipFile):
            validate_archive(path)

    def test_archive_without_csv(self):
        path = self.raw / "empty_csv.zip"

        with ZipFile(path, "w") as archive:
            archive.writestr("example.txt", "test")

        with self.assertRaises(ValueError):
            validate_archive(path)

    def test_existing_download_is_reused(self):
        path = self.create_archive()

        result = download_archive("202610")

        self.assertEqual(result, path)
        self.network.assert_not_called()

    def test_bronze_extraction_and_idempotency(self):
        self.create_archive()

        extract_archive("202610")

        manifest_path = self.bronze / "_manifest.json"

        before = manifest_path.read_bytes()
        manifest = json.loads(before)

        self.assertEqual(manifest["total_rows"], 1)
        self.assertEqual(len(manifest["files"]), 1)

        extract_archive("202610")

        after = manifest_path.read_bytes()

        self.assertEqual(before, after)

    def test_invalid_schema_is_rejected(self):
        self.create_archive(valid_schema=False)

        with self.assertRaises(ValueError):
            extract_archive("202610")

        self.assertFalse(self.bronze.exists())

    def test_successful_pipeline_audit(self):
        self.create_archive()

        result = run_batch("202610")

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["metrics"]["total_records"], 1)
        self.assertEqual(len(result["stages"]), 3)

        for stage in result["stages"]:
            self.assertEqual(stage["status"], "SUCCESS")

        path = (
            self.root / "audit" / "batch"
            / f"{result['run_id']}.json"
        )

        self.assertTrue(path.exists())

        saved_audit = json.loads(path.read_text())
        self.assertEqual(saved_audit["status"], "SUCCESS")

    def test_failed_pipeline_audit(self):
        with self.assertRaises(ValueError):
            run_batch("202613")

        files = list(
            (self.root / "audit" / "batch").glob("*.json")
        )

        self.assertEqual(len(files), 1)

        audit = json.loads(files[0].read_text())

        self.assertEqual(audit["status"], "FAILED")
        self.assertEqual(audit["error_type"], "ValueError")
        self.assertEqual(len(audit["stages"]), 1)
        self.assertEqual(audit["stages"][0]["stage"], "download")
        self.assertEqual(audit["stages"][0]["status"], "FAILED")

        self.network.assert_not_called()


if __name__ == "__main__":
    unittest.main()
