import copy
import json
import unittest

from datetime import datetime, timedelta, timezone

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from src.processing.spark_session import get_spark_session
from src.streaming.kafka_client import get_topic_name
from src.streaming.event_schemas import BRONZE_STREAM_SCHEMA
from src.streaming.parse_events import parse_gbfs_records
from src.streaming.validate_events import classify_events


class StreamingProcessingTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = get_spark_session(
            "StreamingProcessingTests"
        )

        source_time = datetime(
            2026, 12, 21, 11, 40, 10,
            tzinfo=timezone.utc
        )

        station_id = "TEST-STATION-001"

        status_topic = get_topic_name("station_status")

        information_topic = get_topic_name(
            "station_information"
        )

        dead_letter_topic = get_topic_name("dead_letter")

        base = {
            "schema_version": "1.0",
            "source_system": "citibike",
            "event_type": "station_status",
            "gbfs_version": "2.3",
            "source_last_updated": int(source_time.timestamp()),
            "source_updated_at_utc": source_time.isoformat(),
            "source_ttl_seconds": 60,
            "ingested_at_utc": (
                source_time + timedelta(seconds=2)
            ).isoformat(),
            "snapshot_sha256": "a" * 64,
            "record_index": 0,
            "station_id": station_id,
            "event_id": "b" * 64,
            "quality_flags": [],
            "data": {
                "station_id": station_id,
                "num_bikes_available": 15,
                "num_docks_available": 10,
                "num_bikes_disabled": 0,
                "num_docks_disabled": 0,
                "num_ebikes_available": 5,
                "is_installed": True,
                "is_renting": True,
                "is_returning": True
            }
        }

        cls.inputs = []

        def add_case(
            name, event, topic=status_topic,
            key=station_id, raw=None
        ):

            payload = (
                json.dumps(event).encode("utf-8")
                if raw is None else raw
            )

            cls.inputs.append({
                "test_case": name,
                "key": key.encode("utf-8"),
                "value": payload,
                "partition": 0,
                "offset": len(cls.inputs),
                "kafka_timestamp": (
                    source_time + timedelta(seconds=5)
                ),
                "kafka_timestamp_type": 0,
                "topic": topic
            })

        add_case("valid_status", base)

        event = copy.deepcopy(base)

        event["quality_flags"] = [
            "STALE_STATION_REPORT"
        ]

        add_case("warning_status", event)

        event = copy.deepcopy(base)

        event["event_type"] = "station_information"

        event["data"] = {
            "station_id": station_id,
            "name": "Test Station",
            "short_name": "0010.01",
            "capacity": 25,
            "lat": 40.75,
            "lon": -73.98,
            "is_charging": False
        }

        add_case(
            "valid_information",
            event,
            information_topic
        )

        event["data"]["lat"] = 100.0

        add_case(
            "invalid_coordinates",
            event,
            information_topic
        )

        event = copy.deepcopy(base)
        event["data"]["num_bikes_available"] = -1

        add_case("negative_bikes", event)

        event = copy.deepcopy(base)
        event["data"]["station_id"] = "OTHER-STATION"

        add_case("station_mismatch", event)

        add_case(
            "key_mismatch",
            base,
            key="OTHER-STATION"
        )

        event = copy.deepcopy(base)
        event["schema_version"] = "9.0"

        add_case("invalid_version", event)

        event = copy.deepcopy(base)
        event["event_id"] = "invalid-id"

        add_case("invalid_event_id", event)

        event = copy.deepcopy(base)
        event["source_updated_at_utc"] = "not-a-timestamp"

        add_case("invalid_timestamp", event)

        event = copy.deepcopy(base)
        event["source_last_updated"] += 60

        add_case("timestamp_mismatch", event)

        add_case(
            "topic_mismatch",
            base,
            information_topic
        )

        event = copy.deepcopy(base)
        event["event_type"] = "dead_letter"
        event["original_event_type"] = "station_status"
        event["error_type"] = "ValueError"
        event["error_message"] = "Synthetic failure"

        add_case(
            "upstream_dead_letter",
            event,
            dead_letter_topic
        )

        add_case(
            "malformed_json",
            base,
            raw=b'{"broken":'
        )

        add_case(
            "invalid_utf8",
            base,
            raw=b"\xff\xfe"
        )

        add_case("null_payload", base)
        cls.inputs[-1]["value"] = None

        schema = StructType([
            StructField("test_case", StringType()),
            *BRONZE_STREAM_SCHEMA.fields
        ])

        df = cls.spark.createDataFrame(
            cls.inputs,
            schema
        )

        classified = classify_events(
            parse_gbfs_records(df)
        )

        cls.results = {
            row["test_case"]: row
            for row in classified.collect()
        }

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_valid_station_status(self):

        self.assertEqual(
            self.results["valid_status"]["quality_status"],
            "ACCEPTED"
        )

    def test_valid_station_information(self):

        row = self.results["valid_information"]

        self.assertEqual(row["quality_status"], "ACCEPTED")

        self.assertEqual(
            row["event"]["data"]["short_name"],
            "0010.01"
        )

    def test_quality_warning_preserved(self):

        row = self.results["warning_status"]

        self.assertEqual(
            row["quality_status"],
            "ACCEPTED_WITH_WARNINGS"
        )

        self.assertIn(
            "STALE_STATION_REPORT",
            row["warning_reasons"]
        )

    def test_invalid_business_records(self):

        expected = {
            "invalid_coordinates": "INVALID_STATION_LAT",
            "negative_bikes": "INVALID_NUM_BIKES_AVAILABLE",
            "station_mismatch": "STATION_ID_MISMATCH",
            "key_mismatch": "KAFKA_KEY_MISMATCH",
            "invalid_version": "UNSUPPORTED_SCHEMA_VERSION",
            "invalid_event_id": "INVALID_EVENT_ID",
            "invalid_timestamp": "INVALID_EVENT_TIME",
            "timestamp_mismatch": "INVALID_EVENT_TIME",
            "topic_mismatch": "TOPIC_EVENT_TYPE_MISMATCH"
        }

        for name, reason in expected.items():

            with self.subTest(name=name):

                row = self.results[name]

                self.assertEqual(
                    row["quality_status"],
                    "REJECTED"
                )

                self.assertIn(
                    reason,
                    row["rejection_reasons"]
                )

    def test_upstream_dead_letter(self):

        row = self.results["upstream_dead_letter"]

        self.assertEqual(
            row["quality_status"],
            "REJECTED"
        )

        self.assertIn(
            "UPSTREAM_DEAD_LETTER",
            row["rejection_reasons"]
        )

    def test_malformed_payloads(self):

        expected = {
            "malformed_json": "JSON_PARSE_ERROR",
            "invalid_utf8": "INVALID_UTF8",
            "null_payload": "NULL_PAYLOAD"
        }

        for name, reason in expected.items():

            with self.subTest(name=name):

                row = self.results[name]

                self.assertEqual(
                    row["quality_status"],
                    "REJECTED"
                )

                self.assertIn(
                    reason,
                    row["rejection_reasons"]
                )

    def test_input_record_reconciliation(self):

        self.assertEqual(len(self.results), 16)

        clean = sum(
            row["quality_status"] == "ACCEPTED"
            for row in self.results.values()
        )

        warnings = sum(
            row["quality_status"] == "ACCEPTED_WITH_WARNINGS"
            for row in self.results.values()
        )

        rejected = sum(
            row["quality_status"] == "REJECTED"
            for row in self.results.values()
        )

        self.assertEqual(clean, 2)
        self.assertEqual(warnings, 1)
        self.assertEqual(rejected, 13)

    def test_raw_payload_preservation(self):

        for original in self.inputs:

            with self.subTest(
                name=original["test_case"]
            ):

                actual = self.results[
                    original["test_case"]
                ]

                self.assertEqual(
                    actual["key"], original["key"]
                )

                self.assertEqual(
                    actual["value"], original["value"]
                )

                self.assertEqual(
                    actual["offset"], original["offset"]
                )


if __name__ == "__main__":
    unittest.main()
