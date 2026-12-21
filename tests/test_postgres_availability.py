import os
import unittest

from uuid import uuid4

from src.serving.postgres_client import get_connection
from src.serving.bulk_copy import get_table_columns
from src.serving.availability_loader import merge_availability


@unittest.skipUnless(
    os.environ.get("MOBILITY_POSTGRES_INTEGRATION") == "1",
    "PostgreSQL integration tests not enabled"
)
class PostgresAvailabilityTests(unittest.TestCase):

    def setUp(self):

        self.connection = get_connection("loader")

        self.addCleanup(self.connection.close)
        self.addCleanup(self.connection.rollback)

        self.cursor = self.connection.cursor()
        self.addCleanup(self.cursor.close)

        self.query_id = uuid4()

        for table in [
            "availability_probe_target",
            "availability_probe_stage"
        ]:

            self.cursor.execute(f"""
                CREATE TEMP TABLE {table} (
                    LIKE streaming.station_availability
                    INCLUDING CONSTRAINTS
                    INCLUDING INDEXES
                ) ON COMMIT DROP
            """)

        self.columns = get_table_columns(
            self.cursor,
            "streaming",
            "station_availability"
        )

    def put(
        self,
        station="PROBE-A",
        batch=1,
        observations=1,
        query_id=None
    ):

        self.cursor.execute("""
            INSERT INTO pg_temp.availability_probe_stage (
                station_id,
                source_query_id,
                batch_id,
                window_start_utc,
                window_end_utc,
                latest_observation_utc,
                total_observations,
                fresh_observations,
                non_fresh_observations,
                rentable_observations,
                returnable_observations,
                bike_shortage_observations,
                dock_shortage_observations,
                bike_shortage_rate,
                dock_shortage_rate
            )
            VALUES (
                %s, %s, %s,
                '2026-12-21 12:00:00+00',
                '2026-12-21 12:05:00+00',
                '2026-12-21 12:02:00+00',
                %s, %s, 0, %s, %s,
                0, 0, 0.0, 0.0
            )
        """, (
            station,
            query_id or self.query_id,
            batch,
            observations,
            observations,
            observations,
            observations
        ))

    def clear_stage(self):

        self.cursor.execute(
            "TRUNCATE pg_temp.availability_probe_stage"
        )

    def merge(self):

        return merge_availability(
            self.cursor,
            self.columns,
            target_relation=(
                "pg_temp", "availability_probe_target"
            ),
            stage_relation=(
                "pg_temp", "availability_probe_stage"
            )
        )

    def snapshot(self):

        return self.cursor.execute("""
            SELECT *
            FROM pg_temp.availability_probe_target
            ORDER BY station_id, window_start_utc
        """).fetchall()

    def assert_rejected(self, pattern):

        before = self.snapshot()

        with self.assertRaisesRegex(RuntimeError, pattern):
            self.merge()

        self.assertEqual(self.snapshot(), before)

    def test_insert_update_and_replay(self):

        self.put()

        result = self.merge()

        self.assertEqual(result["inserted_rows"], 1)

        self.clear_stage()

        self.put(batch=2, observations=2)
        self.put(station="PROBE-B", batch=2)

        result = self.merge()

        self.assertEqual(result["inserted_rows"], 1)
        self.assertEqual(result["updated_rows"], 1)
        self.assertEqual(result["verified_rows"], 2)

        actual = self.cursor.execute("""
            SELECT station_id, batch_id, total_observations
            FROM pg_temp.availability_probe_target
            ORDER BY station_id
        """).fetchall()

        self.assertEqual(actual, [
            ("PROBE-A", 2, 2),
            ("PROBE-B", 2, 1)
        ])

        before = self.snapshot()

        replay = self.merge()

        self.assertEqual(replay["status"], "SKIPPED")
        self.assertEqual(replay["loaded_rows"], 0)
        self.assertEqual(replay["unchanged_rows"], 2)

        self.assertEqual(self.snapshot(), before)

    def test_stale_revision_rejected(self):

        self.put(batch=2)
        self.merge()

        self.clear_stage()
        self.put(batch=1)

        self.assert_rejected("stale=1")

    def test_conflicting_revision_rejected(self):

        self.put(batch=2)
        self.merge()

        self.clear_stage()
        self.put(batch=2, observations=3)

        self.assert_rejected("conflicts=1")

    def test_query_identity_mismatch_rejected(self):

        self.put()
        self.merge()

        self.clear_stage()
        self.put(batch=2, query_id=uuid4())

        self.assert_rejected("identity=1")

    def test_incomplete_snapshot_rejected(self):

        self.put()
        self.merge()

        self.clear_stage()

        self.assert_rejected("missing=1")

    def test_update_rollback(self):

        self.put()
        self.merge()

        before = self.snapshot()

        self.clear_stage()
        self.put(batch=2, observations=2)

        with self.assertRaisesRegex(
            RuntimeError, "Injected failure"
        ):

            with self.connection.transaction():

                result = self.merge()

                self.assertEqual(
                    result["updated_rows"], 1
                )

                raise RuntimeError("Injected failure")

        self.assertEqual(self.snapshot(), before)


if __name__ == "__main__":
    unittest.main()
