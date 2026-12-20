import csv
import json
import os
import tempfile
import unittest

from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from types import SimpleNamespace

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from src.processing.spark_session import get_spark_session
from src.processing.schemas import (
    TRIP_COLUMNS,
    BRONZE_TRIP_SCHEMA
)
from src.processing.read_bronze import (
    read_bronze_trips,
    get_bronze_inventory
)
from src.processing.timestamp_utils import add_trip_timestamps
from src.processing.clean_trips import clean_trips
from src.processing.deduplicate_trips import resolve_duplicate_trips
from src.processing.run_silver import (
    publish_month,
    validate_source,
    validate_existing,
    sha256_file
)


class SparkProcessingTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)

        environment = patch.dict(
            os.environ,
            {"MOBILITY_DATA_ROOT": cls.temp.name}
        )

        environment.start()
        cls.addClassCleanup(environment.stop)

        cls.spark = get_spark_session("MobilityAutomatedTests")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        self.workspace = tempfile.TemporaryDirectory()
        self.addCleanup(self.workspace.cleanup)

        self.root = Path(self.workspace.name)

        environment = patch.dict(
            os.environ,
            {"MOBILITY_DATA_ROOT": str(self.root)}
        )

        environment.start()
        self.addCleanup(environment.stop)

        self.spark.conf.set("spark.sql.shuffle.partitions", "4")

    def make_row(self, month="202610", **overrides):

        date = f"{month[:4]}-{month[4:]}-01"

        row = {
            "ride_id": "TEST001",
            "rideable_type": "classic_bike",
            "started_at": f"{date} 08:00:00",
            "ended_at": f"{date} 08:15:00",
            "start_station_name": "Station A",
            "start_station_id": "1001.01",
            "end_station_name": "Station B",
            "end_station_id": "1002.01",
            "start_lat": "40.75",
            "start_lng": "-73.98",
            "end_lat": "40.76",
            "end_lng": "-73.97",
            "member_casual": "member",
            "source_month": month,
            "source_file": "part1.csv"
        }

        row.update(overrides)

        return row

    def dataframe(self, rows):

        schema = StructType(
            BRONZE_TRIP_SCHEMA.fields + [
                StructField("source_month", StringType()),
                StructField("source_file", StringType())
            ]
        )

        return self.spark.createDataFrame(rows, schema)

    def write_fixture(self, month, rows):

        directory = (
            self.root / "bronze" / "trips"
            / f"source_month={month}"
        )

        directory.mkdir(parents=True)

        path = directory / f"{month}-part1.csv"

        with path.open("w", newline="", encoding="utf-8") as file:

            writer = csv.DictWriter(
                file,
                fieldnames=TRIP_COLUMNS,
                extrasaction="ignore"
            )

            writer.writeheader()
            writer.writerows(rows)

        manifest = {
            "source_month": month,
            "total_rows": len(rows),
            "files": [
                {
                    "filename": path.name,
                    "rows": len(rows),
                    "size_bytes": path.stat().st_size,
                    "sha256": sha256_file(path)
                }
            ]
        }

        (directory / "_manifest.json").write_text(
            json.dumps(manifest),
            encoding="utf-8"
        )

        return path

    def timestamp_case(self, start, end):

        df = self.spark.createDataFrame(
            [(start, end)],
            "started_at string, ended_at string"
        )

        return add_trip_timestamps(df).first()

    def test_bronze_schema_and_lineage(self):

        self.write_fixture("202610", [self.make_row()])

        df, expected = read_bronze_trips(
            self.spark, "202610"
        )

        self.assertEqual(df.columns, TRIP_COLUMNS + [
            "source_month", "source_file"
        ])

        self.assertEqual(expected, 1)
        self.assertEqual(df.count(), 1)

        row = df.first()

        self.assertEqual(row["source_month"], "202610")
        self.assertEqual(row["start_station_id"], "1001.01")

    def test_missing_bronze_manifest(self):

        with self.assertRaises(FileNotFoundError):
            get_bronze_inventory("202610")

    def test_unexpected_bronze_file(self):

        path = self.write_fixture(
            "202610", [self.make_row()]
        )

        (path.parent / "unexpected.csv").write_text("test")

        with self.assertRaises(ValueError):
            get_bronze_inventory("202610")

    def test_source_checksum_mismatch(self):

        path = self.write_fixture(
            "202610", [self.make_row()]
        )

        original = path.read_bytes()
        path.write_bytes(b"x" + original[1:])

        with self.assertRaises(ValueError):
            validate_source("202610")

    def test_timestamp_precision(self):

        row = self.timestamp_case(
            "2026-10-01 17:52:36.306",
            "2026-10-01 17:54:24.322"
        )

        self.assertEqual(
            row["duration_seconds"], Decimal("108.016")
        )

        self.assertEqual(row["duration_status"], "VALID")

    def test_dst_ambiguity(self):

        row = self.timestamp_case(
            "2026-11-01 01:58:00.018",
            "2026-11-01 01:17:10.726"
        )

        self.assertIsNone(row["duration_seconds"])

        self.assertEqual(
            row["duration_status"], "AMBIGUOUS_TIMESTAMP"
        )

    def test_dst_crossing(self):

        row = self.timestamp_case(
            "2026-11-01 00:50:00",
            "2026-11-01 02:10:00"
        )

        self.assertEqual(
            row["duration_seconds"], Decimal("8400")
        )

    def test_nonexistent_local_timestamp(self):

        row = self.timestamp_case(
            "2026-03-08 02:15:00",
            "2026-03-08 03:15:00"
        )

        self.assertEqual(
            row["started_at_status"], "NONEXISTENT_LOCAL_TIME"
        )

    def test_invalid_timestamp(self):

        row = self.timestamp_case(
            "invalid", "2026-10-01 10:00:00"
        )

        self.assertEqual(
            row["duration_status"], "INVALID_TIMESTAMP"
        )

    def test_negative_duration(self):

        row = self.timestamp_case(
            "2026-10-01 11:00:00",
            "2026-10-01 10:00:00"
        )

        self.assertEqual(
            row["duration_status"], "NON_POSITIVE_DURATION"
        )

    def test_string_normalization(self):

        row = clean_trips(
            self.dataframe([
                self.make_row(
                    ride_id=" TEST001 ",
                    member_casual=" MEMBER "
                )
            ])
        ).first()

        self.assertEqual(row["ride_id"], "TEST001")
        self.assertEqual(row["member_casual"], "member")
        self.assertEqual(row["quality_status"], "ACCEPTED")

    def test_recoverable_quality_issues(self):

        row = clean_trips(
            self.dataframe([
                self.make_row(
                    end_station_id=None,
                    start_lat="999"
                )
            ])
        ).first()

        self.assertEqual(
            row["quality_status"], "ACCEPTED_WITH_WARNINGS"
        )

        self.assertIn(
            "MISSING_END_STATION", row["warning_reasons"]
        )

        self.assertIn(
            "INVALID_COORDINATES", row["warning_reasons"]
        )

        self.assertIsNone(row["start_lat"])
        self.assertEqual(row["raw_record"]["start_lat"], "999")

    def test_critical_quality_rejections(self):

        row = clean_trips(
            self.dataframe([
                self.make_row(
                    ride_id="",
                    member_casual="unknown"
                )
            ])
        ).first()

        self.assertEqual(row["quality_status"], "REJECTED")

        self.assertIn(
            "MISSING_RIDE_ID", row["rejection_reasons"]
        )

        self.assertIn(
            "INVALID_MEMBERSHIP_TYPE", row["rejection_reasons"]
        )

    def test_exact_and_conflicting_duplicates(self):

        rows = [
            self.make_row(ride_id="EXACT001"),
            self.make_row(
                ride_id="EXACT001",
                source_file="part2.csv"
            ),
            self.make_row(ride_id="CONFLICT001"),
            self.make_row(
                ride_id="CONFLICT001",
                source_file="part2.csv",
                member_casual="casual"
            )
        ]

        result = resolve_duplicate_trips(
            clean_trips(self.dataframe(rows))
        ).collect()

        accepted = [
            row for row in result
            if row["quality_status"] != "REJECTED"
        ]

        self.assertEqual(len(result), 4)
        self.assertEqual(len(accepted), 1)
        self.assertEqual(accepted[0]["ride_id"], "EXACT001")
        self.assertEqual(accepted[0]["source_file"], "part1.csv")

        self.assertEqual(
            sum(
                "CONFLICTING_DUPLICATE_RIDE_ID"
                in row["rejection_reasons"]
                for row in result
            ),
            2
        )

    def test_low_disk_space_blocks_publication(self):

        self.write_fixture("202610", [
            self.make_row(ride_id="DISK001")
        ])

        with patch(
            "src.processing.run_silver.shutil.disk_usage",
            return_value=SimpleNamespace(free=4 * 1024**3)
        ):
            with self.assertRaisesRegex(
                RuntimeError,
                "Insufficient free disk space"
            ):
                publish_month(
                    self.spark, "202610", "low-disk-test"
                )

        destination = (
            self.root / "silver" / "trips"
            / "source_month=202610"
        )

        self.assertFalse(destination.exists())


    @patch(
        "src.processing.run_silver.shutil.disk_usage",
        return_value=SimpleNamespace(free=10 * 1024**3)
    )
    def test_publication_replay_and_collision(self, mock_disk_usage):

        self.write_fixture("202610", [
            self.make_row(ride_id="RIDE001"),
            self.make_row(
                ride_id="INVALID001",
                member_casual="unknown"
            )
        ])

        self.write_fixture("202611", [
            self.make_row("202611", ride_id="RIDE002")
        ])

        first = publish_month(
            self.spark, "202610", "initial-test"
        )

        self.assertEqual(first["accepted_records"], 1)
        self.assertEqual(first["rejected_records"], 1)
        self.assertEqual(first["publication_status"], "PUBLISHED")

        directory = (
            self.root / "silver" / "trips"
            / "source_month=202610"
        )

        manifest_path = directory / "_manifest.json"
        before = manifest_path.read_bytes()

        second = publish_month(
            self.spark, "202611", "incremental-test"
        )

        self.assertEqual(second["publication_status"], "PUBLISHED")

        replay = publish_month(
            self.spark, "202610", "replay-test"
        )

        self.assertEqual(replay["publication_status"], "SKIPPED")
        self.assertEqual(before, manifest_path.read_bytes())

        self.write_fixture("202612", [
            self.make_row("202612", ride_id="RIDE001")
        ])

        with self.assertRaisesRegex(ValueError, "Cross-month"):
            publish_month(
                self.spark, "202612", "collision-test"
            )

        self.assertFalse(
            (directory.parent / "source_month=202612").exists()
        )

        # Deliberately corrupt an isolated synthetic Parquet file.
        parquet_file = next(
            (directory / "accepted").glob("*.parquet")
        )

        parquet_file.write_bytes(b"synthetic-corruption")

        with self.assertRaises(ValueError):
            validate_existing(
                directory,
                "202610",
                first["source_records"],
                first["source_manifest_sha256"]
            )


if __name__ == "__main__":
    unittest.main()
