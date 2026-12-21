import hashlib
import json
import tempfile
import unittest
import uuid

from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import functions as F

from src.processing.spark_session import get_spark_session
from src.streaming.availability_mart import build_availability_mart
from src.streaming.revision_sink import publish_revision


class StreamingAvailabilityTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark_session(
            "StreamingAvailabilityTests"
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def make_batch(self):
        return self.spark.createDataFrame(
            [
                ("S1", "2026-12-21 13:00:00", 2),
                ("S2", "2026-12-21 13:00:00", 3)
            ],
            """
            station_id string,
            window_start_utc string,
            total_observations long
            """
        ).withColumn(
            "window_start_utc",
            F.to_timestamp("window_start_utc")
        )

    def fingerprint(self, path):
        return {
            str(file.relative_to(path)):
            hashlib.sha256(file.read_bytes()).hexdigest()
            for file in path.rglob("*")
            if file.is_file()
        }

    def test_availability_metrics(self):

        now = datetime(
            2026, 12, 21, 13, 0,
            tzinfo=timezone.utc
        )

        stale = now - timedelta(minutes=10)

        rows = [
            ("station_status", "S1", now, now,
             (0, 4, True, True, True)),

            ("station_status", "S1", now, now,
             (5, 0, True, True, True)),

            ("station_status", "S1", now, stale,
             (0, 0, True, True, True)),

            ("station_status", "S1", now, now,
             (0, 0, False, False, False))
        ]

        df = self.spark.createDataFrame(
            rows,
            """
            event_type string,
            station_id string,
            event_time_utc timestamp,
            station_reported_at_utc timestamp,
            data struct<
                num_bikes_available:int,
                num_docks_available:int,
                is_installed:boolean,
                is_renting:boolean,
                is_returning:boolean
            >
            """
        )

        results = build_availability_mart(df).collect()

        self.assertEqual(len(results), 1)

        row = results[0]

        self.assertEqual(row["total_observations"], 4)
        self.assertEqual(row["fresh_observations"], 3)
        self.assertEqual(row["bike_shortage_observations"], 1)
        self.assertEqual(row["dock_shortage_observations"], 1)

    def test_revision_replay_and_conflict(self):

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)

            output = root / "output"
            checkpoint = root / "checkpoint"

            checkpoint.mkdir()

            (checkpoint / "metadata").write_text(
                json.dumps({"id": str(uuid.uuid4())})
            )

            policy = {"version": "test-v1"}

            batch = self.make_batch()

            publish_revision(
                batch, 0, output, checkpoint,
                policy, "snappy"
            )

            before = self.fingerprint(output)

            publish_revision(
                batch, 0, output, checkpoint,
                policy, "snappy"
            )

            self.assertEqual(
                self.fingerprint(output), before
            )

            modified = batch.withColumn(
                "total_observations",
                F.col("total_observations") + 1
            )

            with self.assertRaises(RuntimeError):
                publish_revision(
                    modified, 0, output, checkpoint,
                    policy, "snappy"
                )

            self.assertEqual(
                self.fingerprint(output), before
            )


    def test_interrupted_batch_recovery(self):

        from pyspark.errors import StreamingQueryException

        with tempfile.TemporaryDirectory() as directory:

            root = Path(directory)
            source = root / "source"
            output = root / "output"
            checkpoint = root / "checkpoint"

            batch = self.make_batch()

            batch.write.parquet(str(source))

            policy = {"version": "recovery-test-v1"}

            def start_query(fail):

                def writer(df, batch_id):

                    publish_revision(
                        df, batch_id, output, checkpoint,
                        policy, "snappy"
                    )

                    if fail:
                        raise RuntimeError(
                            "INJECTED_POST_PUBLICATION_FAILURE"
                        )

                return (
                    self.spark.readStream
                    .schema(batch.schema)
                    .parquet(str(source))
                    .writeStream
                    .foreachBatch(writer)
                    .option("checkpointLocation", str(checkpoint))
                    .trigger(availableNow=True)
                    .start()
                )

            first = start_query(True)

            try:
                with self.assertRaises(StreamingQueryException) as error:
                    first.awaitTermination(120)

                self.assertIn(
                    "INJECTED_POST_PUBLICATION_FAILURE",
                    str(error.exception)
                )
            finally:
                if first.isActive:
                    first.stop()

            self.assertTrue((output / "batch_id=0").exists())

            commit = checkpoint / "commits" / "0"

            self.assertFalse(commit.exists())

            before = self.fingerprint(output)

            second = start_query(False)

            try:
                self.assertTrue(second.awaitTermination(120))
                self.assertEqual(first.id, second.id)
            finally:
                if second.isActive:
                    second.stop()

            self.assertTrue(commit.exists())

            self.assertEqual(
                self.fingerprint(output), before
            )

            print("INTERRUPTED BATCH RECOVERY: PASSED")


if __name__ == "__main__":
    unittest.main()
