import tempfile
import unittest

from pathlib import Path
from datetime import datetime, timezone

from src.processing.spark_session import get_spark_session
from src.streaming.run_silver_events import deduplicate_events


class StatefulStreamingTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = get_spark_session(
            "StatefulStreamingTests"
        )

        cls.spark.conf.set(
            "spark.sql.shuffle.partitions",
            "2"
        )

        cls.spark.conf.set(
            "spark.sql.adaptive.enabled",
            "false"
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_batch_dataframe_rejected(self):

        with self.assertRaises(ValueError):

            deduplicate_events(
                self.spark.range(10),
                "2 hours"
            )

    def test_deduplication_recovery_and_late_data(self):

        schema = (
            "event_id string, "
            "event_time_utc timestamp, "
            "payload string"
        )

        with tempfile.TemporaryDirectory(
            prefix="mobility-stateful-test-"
        ) as temporary:

            root = Path(temporary)

            source = root / "input"
            output = root / "output"
            checkpoint = root / "checkpoint"

            def write_events(events):

                records = [
                    (
                        event_id,
                        datetime.fromisoformat(timestamp)
                        .replace(tzinfo=timezone.utc),
                        event_id
                    )
                    for event_id, timestamp in events
                ]

                self.spark.createDataFrame(
                    records,
                    schema
                ).coalesce(1).write.mode(
                    "append"
                ).parquet(str(source))

            def run_query():

                stream = (
                    self.spark.readStream
                    .schema(schema)
                    .option("maxFilesPerTrigger", "1")
                    .parquet(str(source))
                )

                unique = deduplicate_events(
                    stream,
                    "2 hours"
                )

                query = (
                    unique.writeStream
                    .format("parquet")
                    .outputMode("append")
                    .option(
                        "checkpointLocation",
                        str(checkpoint)
                    )
                    .trigger(availableNow=True)
                    .start(str(output))
                )

                try:

                    if not query.awaitTermination(120):
                        self.fail("Streaming test timed out")

                    self.assertIsNone(query.exception())

                    return (
                        str(query.id),
                        str(query.runId),
                        query.recentProgress
                    )

                finally:

                    if query.isActive:
                        query.stop()

            def output_ids():

                return sorted(
                    row["event_id"]
                    for row in self.spark.read.parquet(
                        str(output)
                    ).select("event_id").collect()
                )

            def dropped_rows(progress):

                duplicates = 0
                late = 0

                for batch in progress:

                    for state in batch.get(
                        "stateOperators", []
                    ):

                        duplicates += state.get(
                            "customMetrics", {}
                        ).get(
                            "numDroppedDuplicateRows", 0
                        )

                        late += state.get(
                            "numRowsDroppedByWatermark", 0
                        )

                return duplicates, late

            # Wave 1: duplicate within the first micro-batch.
            write_events([
                ("A", "2026-12-21T10:00:00"),
                ("A", "2026-12-21T10:00:00"),
                ("B", "2026-12-21T10:01:00")
            ])

            query_id, run_id, progress = run_query()

            self.assertEqual(output_ids(), ["A", "B"])

            duplicates, _ = dropped_rows(progress)

            self.assertGreaterEqual(duplicates, 1)

            print("Within-batch deduplication: PASSED")

            # Wave 2: restart and submit an earlier event again.
            write_events([
                ("A", "2026-12-21T10:00:00"),
                ("C", "2026-12-21T10:10:00")
            ])

            next_query, next_run, progress = run_query()

            self.assertEqual(query_id, next_query)

            self.assertNotEqual(run_id, next_run)

            self.assertEqual(
                output_ids(), ["A", "B", "C"]
            )

            duplicates, _ = dropped_rows(progress)

            self.assertGreaterEqual(duplicates, 1)

            print("Checkpoint state recovery: PASSED")

            # Waves 3 and 4: advance the event-time watermark.
            write_events([
                ("D", "2026-12-21T13:00:00")
            ])

            run_query()

            write_events([
                ("ADVANCE", "2026-12-21T13:05:00")
            ])

            run_query()

            print("Watermark advancement: PASSED")

            # Wave 5: one late, one timely and one duplicate event.
            write_events([
                ("E", "2026-12-21T10:30:00"),
                ("F", "2026-12-21T12:50:00"),
                ("D", "2026-12-21T13:00:00")
            ])

            next_query, _, progress = run_query()

            duplicates, late = dropped_rows(progress)

            self.assertEqual(query_id, next_query)

            self.assertEqual(
                output_ids(),
                ["A", "ADVANCE", "B", "C", "D", "F"]
            )

            self.assertGreaterEqual(duplicates, 1)

            self.assertGreaterEqual(late, 1)

            print("Late-arriving event exclusion: PASSED")
            print("Timely event acceptance: PASSED")
            print("Recovered-state deduplication: PASSED")

            # Wave 6: replay without introducing new input.
            previous = output_ids()

            run_query()

            self.assertEqual(output_ids(), previous)

            self.assertEqual(len(previous), 6)

            print("No-input replay: PASSED")


if __name__ == "__main__":
    unittest.main()
