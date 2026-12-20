import json
import os
import tempfile
import unittest

from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from pyspark.sql import functions as F

from src.settings import get_data_root, load_config
from src.processing.spark_session import get_spark_session

from src.modeling.dim_date import build_date_dimension

from src.modeling.dim_station import (
    make_station_key,
    build_station_dimension,
    read_gbfs_stations
)

from src.modeling.dim_bike_type import (
    build_bike_type_dimension,
    make_bike_type_key
)

from src.modeling.dim_membership import (
    build_membership_dimension,
    make_membership_key
)

from src.modeling.fact_trips import (
    build_fact_trips,
    validate_fact_trips
)

from src.modeling.analytical_marts import (
    build_hourly_demand,
    build_daily_demand,
    build_route_performance,
    build_station_performance,
    build_bike_type_demand,
    build_membership_demand
)

from src.modeling.reconcile_gold import reconcile_ride_ids
from src.modeling.read_silver import get_silver_inventory
from src.modeling.run_gold import run_gold

from src.modeling.gold_storage import (
    parquet_inventory,
    verify_inventory,
    sha256_file,
    require_disk_space
)


class GoldSparkTests(unittest.TestCase):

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

        cls.spark = get_spark_session(
            "GoldSyntheticTests"
        )

        cls.addClassCleanup(cls.spark.stop)

        cls.spark.conf.set(
            "spark.sql.shuffle.partitions", "4"
        )

        schema = """
            ride_id string,
            source_month string,
            source_file string,
            trip_date date,
            trip_hour int,
            duration_seconds decimal(20,6),
            duration_status string,
            quality_status string,
            started_at_local timestamp_ntz,
            ended_at_local timestamp_ntz,
            started_at_utc timestamp,
            ended_at_utc timestamp,
            warning_reasons array<string>,
            start_station_id string,
            start_station_name string,
            start_lat double,
            start_lng double,
            end_station_id string,
            end_station_name string,
            end_lat double,
            end_lng double,
            rideable_type string,
            member_casual string
        """

        def make_trip(ride_id, start, end, hour, seconds):

            local = datetime(2026, 11, 1, hour, 0)

            ambiguous = seconds is None

            warnings = []

            if ambiguous:
                warnings.append("AMBIGUOUS_TIMESTAMP")

            if start is None:
                warnings.append("MISSING_START_STATION_ID")

            return (

                ride_id,
                "202611",
                "synthetic.csv",
                date(2026, 11, 1),
                hour,

                Decimal(seconds) if seconds is not None else None,

                "AMBIGUOUS_TIMESTAMP" if ambiguous else "VALID",

                "ACCEPTED_WITH_WARNINGS" if warnings else "ACCEPTED",

                local,

                local + timedelta(seconds=seconds or 60),

                None,
                None,
                warnings,

                start,
                f"Station {start}" if start else None,
                40.75 if start else None,
                -73.98 if start else None,

                end,
                f"Station {end}",
                40.76,
                -73.97,

                "classic_bike" if ride_id == "R1" else "electric_bike",

                "casual" if ride_id == "R1" else "member"
            )

        cls.trips = cls.spark.createDataFrame(
            [
                make_trip("R1", "A", "B", 0, 60),
                make_trip("R2", "B", "A", 0, 120),
                make_trip("R3", "A", "A", 1, None),
                make_trip("R4", None, "B", 2, 180)
            ],
            schema
        )

        gbfs = cls.spark.createDataFrame(
            [
                (
                    "A", "UUID-A", "GBFS Station A",
                    40.75, -73.98, 20,
                    "2026-12-01T00:00:00+00:00"
                )
            ],
            """
            station_id string,
            gbfs_station_uuid string,
            gbfs_station_name string,
            gbfs_latitude double,
            gbfs_longitude double,
            gbfs_capacity int,
            gbfs_snapshot_at_utc string
            """
        )

        cls.dimensions = {

            "dim_date":
                build_date_dimension(cls.spark, ["202611"]),

            "dim_station":
                build_station_dimension(
                    cls.spark, [cls.trips], gbfs
                ).cache(),

            "dim_bike_type":
                build_bike_type_dimension(cls.spark),

            "dim_membership":
                build_membership_dimension(cls.spark)
        }

        cls.fact = build_fact_trips(
            cls.trips
        ).cache()

        cls.manifest = {
            "source_month": "202611",
            "accepted_records": 4,
            "clean_records": 2,
            "warning_records": 2,
            "ambiguous_duration_records": 1
        }

    def test_date_dimension_leap_year(self):

        df = build_date_dimension(
            self.spark, ["202402", "202402"]
        )

        self.assertEqual(df.count(), 29)

    def test_invalid_calendar_month(self):

        with self.assertRaises(ValueError):

            build_date_dimension(
                self.spark, ["202613"]
            )

    def test_category_keys(self):

        df = self.spark.createDataFrame(
            [
                (" ELECTRIC_BIKE ", " MEMBER "),
                (None, None),
                ("unexpected", "unexpected")
            ],
            "bike string, membership string"
        )

        rows = df.select(
            make_bike_type_key(
                F.col("bike")
            ).alias("bike_key"),

            make_membership_key(
                F.col("membership")
            ).alias("membership_key")
        ).collect()

        self.assertEqual(
            [(r["bike_key"], r["membership_key"]) for r in rows],
            [(2, 1), (0, 0), (0, 0)]
        )

    def test_station_key_stability(self):

        df = self.spark.createDataFrame(
            [("123.01",), (" 123.01 ",), ("0123.01",), (None,)],
            "station_id string"
        )

        rows = df.withColumn(
            "key",
            make_station_key(F.col("station_id"))
        ).collect()

        self.assertEqual(rows[0]["key"], rows[1]["key"])

        self.assertNotEqual(rows[0]["key"], rows[2]["key"])

        self.assertEqual(rows[3]["key"], "UNKNOWN")

    def test_station_dimension_mapping(self):

        rows = self.dimensions["dim_station"].collect()

        self.assertEqual(len(rows), 3)

        by_id = {
            row["station_id"]: row
            for row in rows
        }

        self.assertEqual(
            by_id["A"]["gbfs_match_status"], "MATCHED"
        )

        self.assertEqual(
            by_id["B"]["gbfs_match_status"], "UNMATCHED"
        )

        self.assertEqual(
            by_id[None]["station_key"], "UNKNOWN"
        )

        self.assertEqual(
            by_id[None]["endpoint_observations"], 1
        )

        self.assertEqual(
            sum(row["endpoint_observations"] for row in rows),
            8
        )

    def test_fact_reconciliation(self):

        result = validate_fact_trips(
            self.fact,
            self.dimensions,
            self.manifest
        )

        self.assertEqual(result["status"], "SUCCESS")

        self.assertEqual(result["total_records"], 4)

        self.assertEqual(result["ambiguous_duration_records"], 1)

    def test_orphan_station_rejection(self):

        dimensions = dict(self.dimensions)

        dimensions["dim_station"] = (
            dimensions["dim_station"].filter(
                F.col("station_id").isNull()
                | (F.col("station_id") != "B")
            )
        )

        result = validate_fact_trips(
            self.fact,
            dimensions,
            self.manifest
        )

        self.assertEqual(result["status"], "FAILED")

        self.assertGreater(
            result["orphan_end_station_key"], 0
        )

    def test_hourly_and_daily_demand(self):

        hourly = build_hourly_demand(
            self.fact,
            self.dimensions["dim_date"],
            "202611"
        )

        rows = hourly.collect()

        self.assertEqual(len(rows), 720)

        self.assertEqual(
            sum(row["trip_count"] for row in rows),
            4
        )

        self.assertTrue(
            all(
                row["average_duration_seconds"] is None
                for row in rows
                if row["trip_count"] == 0
            )
        )

        daily = build_daily_demand(hourly)

        busiest = daily.filter(
            F.col("date_key") == 20261101
        ).first()

        self.assertEqual(busiest["trip_count"], 4)

        self.assertEqual(
            busiest["average_duration_seconds"],
            Decimal("120")
        )

    def test_route_and_station_flow(self):

        routes = build_route_performance(self.fact)

        rows = routes.collect()

        self.assertEqual(len(rows), 4)

        self.assertEqual(
            sum(row["trip_count"] for row in rows),
            4
        )

        self.assertEqual(
            sum(
                row["is_same_station"] is True
                for row in rows
            ),
            1
        )

        stations = build_station_performance(routes).collect()

        self.assertEqual(
            sum(row["departure_count"] for row in stations),
            4
        )

        self.assertEqual(
            sum(row["arrival_count"] for row in stations),
            4
        )

        self.assertEqual(
            sum(row["net_inflow"] for row in stations),
            0
        )

    def test_category_mart_reconciliation(self):

        for mart in [
            build_bike_type_demand(self.fact),
            build_membership_demand(self.fact)
        ]:

            rows = mart.collect()

            self.assertEqual(
                sum(row["trip_count"] for row in rows),
                4
            )

            self.assertEqual(
                sum(row["valid_duration_trip_count"] for row in rows),
                3
            )

    def test_exact_ride_id_reconciliation(self):

        result = reconcile_ride_ids(
            [self.trips],
            [self.fact]
        )

        self.assertEqual(result["unique_gold_ids"], 4)

        self.assertEqual(result["missing_gold_ids"], 0)

        self.assertEqual(result["duplicate_gold_ids"], 0)

    def test_ride_id_defects_are_detected(self):

        schema = "ride_id string, source_month string"

        silver = self.spark.createDataFrame(
            [
                ("A", "202610"),
                ("B", "202610"),
                ("C", "202610")
            ],
            schema
        )

        gold = self.spark.createDataFrame(
            [
                ("A", "202610"),
                ("A", "202610"),
                ("C", "202611"),
                ("D", "202610")
            ],
            schema
        )

        result = reconcile_ride_ids(
            [silver], [gold]
        )

        self.assertEqual(result["duplicate_gold_ids"], 1)

        self.assertEqual(result["missing_gold_ids"], 1)

        self.assertEqual(result["unexpected_gold_ids"], 1)

        self.assertEqual(result["month_mismatch_ids"], 1)


class GoldStorageTests(unittest.TestCase):

    def setUp(self):

        self.temp = tempfile.TemporaryDirectory()

        self.addCleanup(self.temp.cleanup)

        environment = patch.dict(
            os.environ,
            {"MOBILITY_DATA_ROOT": self.temp.name}
        )

        environment.start()

        self.addCleanup(environment.stop)

        self.root = get_data_root()

    def test_checksum_tampering_detected(self):

        path = self.root / "part.parquet"

        path.write_bytes(b"original")

        inventory = parquet_inventory(self.root)

        verify_inventory(self.root, inventory)

        path.write_bytes(b"modified")

        with self.assertRaises(ValueError):

            verify_inventory(self.root, inventory)

    def create_silver_fixture(self):

        config = load_config()

        partition = (
            self.root
            / config["storage"]["silver_trips"]
            / "source_month=202610"
        )

        accepted = partition / "accepted"

        accepted.mkdir(parents=True)

        path = accepted / "part.parquet"

        path.write_bytes(b"synthetic fixture")

        manifest = {
            "pipeline_version": "silver-v1",
            "source_month": "202610",
            "source_records": 1,
            "accepted_records": 1,
            "rejected_records": 0,
            "clean_records": 1,
            "warning_records": 0,
            "files": [{
                "filename": "accepted/part.parquet",
                "size_bytes": path.stat().st_size,
                "sha256": sha256_file(path)
            }]
        }

        (partition / "_manifest.json").write_text(
            json.dumps(manifest)
        )

        return path

    def test_silver_inventory_validation(self):

        path = self.create_silver_fixture()

        paths, manifest = get_silver_inventory("202610")

        self.assertEqual(paths, [str(path)])

        self.assertEqual(manifest["accepted_records"], 1)

    def test_extra_silver_file_rejected(self):

        path = self.create_silver_fixture()

        (path.parent / "extra.parquet").write_bytes(b"extra")

        with self.assertRaises(ValueError):

            get_silver_inventory("202610")

    def test_gold_disk_guard(self):

        with patch(
            "src.modeling.gold_storage.shutil.disk_usage",
            return_value=SimpleNamespace(free=1)
        ):

            with self.assertRaises(RuntimeError):

                require_disk_space()

    def test_duplicate_gbfs_short_code_rejected(self):

        config = load_config()

        directory = (
            self.root / config["storage"]["raw_gbfs"]
        )

        directory.mkdir(parents=True)

        records = []

        for uuid_value in ["UUID-1", "UUID-2"]:

            records.append({
                "station_id": uuid_value,
                "short_name": "1001.01",
                "name": "Test Station",
                "lat": 40.75,
                "lon": -73.98,
                "capacity": 20
            })

        payload = {
            "version": config["gbfs"]["expected_version"],
            "last_updated": 1797706378,
            "data": {"stations": records}
        }

        (directory / "station_information.json").write_text(
            json.dumps(payload)
        )

        # Validation rejects duplicates before Spark execution.
        with self.assertRaises(ValueError):

            read_gbfs_stations(None)

    def test_invalid_month_failure_audit(self):

        with self.assertRaises(ValueError):

            run_gold("202613")

        self.assert_failed_audit("ValueError")

    def test_missing_source_failure_audit(self):

        with self.assertRaises(FileNotFoundError):

            run_gold("202610")

        self.assert_failed_audit("FileNotFoundError")

    def assert_failed_audit(self, expected_error):

        config = load_config()["gold"]

        directory = self.root / config["audit_dir"]

        files = list(directory.glob("*.json"))

        self.assertEqual(len(files), 1)

        audit = json.loads(files[0].read_text())

        self.assertEqual(audit["status"], "FAILED")

        self.assertEqual(audit["error_type"], expected_error)

        self.assertFalse(
            (self.root / config["publications"]).exists()
        )


if __name__ == "__main__":
    unittest.main()
