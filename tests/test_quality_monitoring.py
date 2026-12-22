import unittest

from datetime import datetime, timedelta, timezone

from src.quality.monitoring import observation_age

from src.quality.postgres_streaming import (
    ordered_rows,
    compare_ordered_rows
)


class FreshnessMonitoringTests(unittest.TestCase):

    def setUp(self):

        self.now = datetime(
            2026, 12, 22, 10, 0,
            tzinfo=timezone.utc
        )

    def test_fresh_observation(self):

        latest = self.now - timedelta(seconds=60)

        result = observation_age(latest, self.now)

        self.assertEqual(
            result["latest_observation_age_seconds"],
            60
        )

        self.assertEqual(
            result["future_timestamp_seconds"], 0
        )

    def test_stale_observation(self):

        latest = self.now - timedelta(hours=2)

        result = observation_age(latest, self.now)

        self.assertEqual(
            result["latest_observation_age_seconds"],
            7200
        )

    def test_future_observation(self):

        latest = self.now + timedelta(seconds=120)

        result = observation_age(latest, self.now)

        self.assertEqual(
            result["latest_observation_age_seconds"], 0
        )

        self.assertEqual(
            result["future_timestamp_seconds"], 120
        )

    def test_missing_observation(self):

        result = observation_age(None, self.now)

        self.assertIsNone(
            result["latest_observation_age_seconds"]
        )

        self.assertIsNone(
            result["future_timestamp_seconds"]
        )

    def test_naive_timestamp_rejected(self):

        latest = self.now.replace(tzinfo=None)

        with self.assertRaises(ValueError):
            observation_age(latest, self.now)


class OrderedRowReconciliationTests(unittest.TestCase):

    def setUp(self):

        self.timestamp = datetime(
            2026, 12, 22, 10, 0,
            tzinfo=timezone.utc
        )

    def row(self, station, value):

        return (station, self.timestamp, value)

    def test_matching_rows(self):

        rows = [
            self.row("A", 10),
            self.row("B", 20)
        ]

        result = compare_ordered_rows(rows, rows)

        self.assertEqual(result, {
            "matching_postgres_rows": 2,
            "missing_postgres_rows": 0,
            "unexpected_postgres_rows": 0,
            "mismatched_postgres_rows": 0
        })

    def test_missing_unexpected_and_mismatched_rows(self):

        expected = [
            self.row("A", 10),
            self.row("B", 20),
            self.row("C", 30)
        ]

        actual = [
            self.row("A", 10),
            self.row("B", 25),
            self.row("D", 40)
        ]

        result = compare_ordered_rows(
            expected, actual
        )

        self.assertEqual(result, {
            "matching_postgres_rows": 1,
            "missing_postgres_rows": 1,
            "unexpected_postgres_rows": 1,
            "mismatched_postgres_rows": 1
        })

    def test_empty_inputs(self):

        result = compare_ordered_rows([], [])

        self.assertTrue(
            all(value == 0 for value in result.values())
        )

    def test_duplicate_keys_rejected(self):

        rows = [
            self.row("A", 10),
            self.row("A", 20)
        ]

        with self.assertRaises(ValueError):
            list(ordered_rows(rows))

    def test_unordered_keys_rejected(self):

        rows = [
            self.row("B", 20),
            self.row("A", 10)
        ]

        with self.assertRaises(ValueError):
            list(ordered_rows(rows))

    def test_null_key_rejected(self):

        with self.assertRaises(ValueError):
            list(ordered_rows([
                self.row(None, 10)
            ]))


if __name__ == "__main__":
    unittest.main()
