import json
import tempfile
import unittest

from pathlib import Path
from datetime import datetime, timezone
from unittest.mock import patch

from src.modeling.gold_storage import (
    parquet_inventory,
    sha256_file
)

from src.serving.gold_source import (
    DIMENSIONS,
    MARTS,
    read_gold_source,
    record_count
)

from src.serving.bulk_copy import convert_row


class PostgresSourceTests(unittest.TestCase):

    def write_json(self, path, payload):

        path.parent.mkdir(parents=True, exist_ok=True)

        path.write_text(
            json.dumps(payload, sort_keys=True)
        )

    def make_file(self, path):

        path.parent.mkdir(parents=True, exist_ok=True)

        path.write_bytes(b"temporary inventory fixture")

    def setUp(self):

        temporary = tempfile.TemporaryDirectory()

        self.addCleanup(temporary.cleanup)

        self.root = Path(temporary.name)

        self.month = "202610"
        self.version = "a" * 64

        self.dimensions = (
            self.root / "gold/dimensions"
            / f"version={self.version}"
        )

        self.publication = (
            self.root / "gold/publications"
            / f"source_month={self.month}"
        )

        self.silver_manifest = (
            self.root / "silver/trips"
            / f"source_month={self.month}"
            / "_manifest.json"
        )

        self.dimension_manifest = (
            self.dimensions / "_manifest.json"
        )

        self.publication_manifest = (
            self.publication / "_manifest.json"
        )

        self.write_json(self.silver_manifest, {
            "source_month": self.month,
            "accepted_records": 2
        })

        for name in DIMENSIONS:

            self.make_file(
                self.dimensions / name / "data.parquet"
            )

        dimension_counts = {
            name: 1 for name in DIMENSIONS
        }

        self.write_json(self.dimension_manifest, {
            "dimension_version": self.version,
            "inputs": {"source_months": [self.month]},
            "metrics": dimension_counts,
            "files": parquet_inventory(self.dimensions)
        })

        self.make_file(
            self.publication
            / "facts/fact_trips/data.parquet"
        )

        marts = {}

        for name in MARTS:

            self.make_file(
                self.publication
                / "marts" / name / "data.parquet"
            )

            marts[name] = {
                "records": 1,
                "trip_count": 2,
                "departures": 2,
                "arrivals": 2
            }

        self.write_json(self.publication_manifest, {
            "source_month": self.month,
            "pipeline_version": "gold-v1",
            "dimension_version": self.version,
            "dimension_manifest_sha256":
                sha256_file(self.dimension_manifest),
            "source_manifest_sha256":
                sha256_file(self.silver_manifest),
            "metrics": {
                "fact": {
                    "total_records": 2,
                    "status": "SUCCESS",
                    "record_count_difference": 0
                },
                "dimensions": dimension_counts,
                "marts": marts
            },
            "files": parquet_inventory(self.publication)
        })

        config = {
            "storage": {
                "gold": "gold",
                "silver_trips": "silver/trips"
            },
            "gold": {"pipeline_version": "gold-v1"}
        }

        config_patch = patch(
            "src.serving.gold_source.load_config",
            return_value=config
        )

        root_patch = patch(
            "src.serving.gold_source.get_data_root",
            return_value=self.root
        )

        config_patch.start()
        root_patch.start()

        self.addCleanup(config_patch.stop)
        self.addCleanup(root_patch.stop)

    def test_valid_source(self):

        source = read_gold_source(self.month)

        self.assertEqual(source["source_trip_count"], 2)
        self.assertEqual(
            sum(source["dimension_counts"].values()), 4
        )
        self.assertEqual(
            sum(source["mart_counts"].values()), 6
        )

    def test_modified_parquet_rejected(self):

        path = (
            self.publication
            / "marts/mart_daily_demand/data.parquet"
        )

        path.write_bytes(b"modified fixture")

        with self.assertRaisesRegex(
            ValueError, "Gold inventory mismatch"
        ):
            read_gold_source(self.month)

    def test_unregistered_file_rejected(self):

        self.make_file(
            self.publication
            / "marts/mart_daily_demand/extra.parquet"
        )

        with self.assertRaisesRegex(
            ValueError, "Gold inventory mismatch"
        ):
            read_gold_source(self.month)

    def test_modified_dimension_manifest_rejected(self):

        with self.dimension_manifest.open("a") as file:
            file.write("\n")

        with self.assertRaisesRegex(
            ValueError, "Dimension manifest checksum mismatch"
        ):
            read_gold_source(self.month)

    def test_modified_silver_manifest_rejected(self):

        with self.silver_manifest.open("a") as file:
            file.write("\n")

        with self.assertRaisesRegex(
            ValueError, "Silver manifest checksum mismatch"
        ):
            read_gold_source(self.month)

    def test_invalid_month_rejected(self):

        with self.assertRaisesRegex(
            ValueError, "Invalid source month"
        ):
            read_gold_source("../202610")

    def test_trip_count_mismatch_rejected(self):

        manifest = json.loads(
            self.publication_manifest.read_text()
        )

        manifest["metrics"]["fact"]["total_records"] = 3

        self.write_json(
            self.publication_manifest, manifest
        )

        with self.assertRaisesRegex(
            ValueError, "Silver-to-Gold record count mismatch"
        ):
            read_gold_source(self.month)

    def test_invalid_record_count_rejected(self):

        for value in [-1, True, 1.5, None]:

            with self.subTest(value=value):

                with self.assertRaises(ValueError):
                    record_count(value)

    def test_utc_microsecond_conversion(self):

        actual = convert_row(
            (1234567, "station", None),
            [0, 2]
        )

        expected = (
            datetime(
                1970, 1, 1, 0, 0, 1, 234567,
                tzinfo=timezone.utc
            ),
            "station",
            None
        )

        self.assertEqual(actual, expected)


if __name__ == "__main__":
    unittest.main()
