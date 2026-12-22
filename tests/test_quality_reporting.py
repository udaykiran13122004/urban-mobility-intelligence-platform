import io
import json
import tempfile
import unittest

from contextlib import redirect_stdout
from decimal import Decimal
from pathlib import Path

from src.quality.reporting import (
    normalize_evidence,
    create_report,
    write_report
)

from src.quality.alerts import build_alerts
from src.quality.run_quality import run_quality


def healthy_collector():

    return {
        "metrics": {
            "latest_observation_age_seconds": 60,
            "future_timestamp_seconds": 0,
            "fresh_observation_ratio": Decimal("0.98")
        }
    }


class QualityReportingTests(unittest.TestCase):

    def test_evidence_normalization(self):

        evidence = {
            "decimal": Decimal("123.456789"),
            "invalid": float("nan"),
            "nested": (1, None, True)
        }

        self.assertEqual(
            normalize_evidence(evidence),
            {
                "decimal": "123.456789",
                "invalid": None,
                "nested": [1, None, True]
            }
        )

    def test_report_round_trip(self):

        report = create_report(
            "freshness", healthy_collector
        )

        self.assertEqual(report["status"], "PASSED")
        self.assertIsNone(report["execution_error"])

        with tempfile.TemporaryDirectory() as directory:

            path = write_report(report, directory)

            saved = json.loads(path.read_text())

            self.assertEqual(saved, report)

    def test_duplicate_report_rejected(self):

        report = create_report(
            "freshness", healthy_collector
        )

        with tempfile.TemporaryDirectory() as directory:

            write_report(report, directory)

            with self.assertRaises(FileExistsError):
                write_report(report, directory)

    def test_invalid_scope_rejected(self):

        report = create_report(
            "freshness", healthy_collector
        )

        report["scope"] = "../invalid"

        with tempfile.TemporaryDirectory() as directory:

            with self.assertRaises(ValueError):
                write_report(report, directory)

    def test_collection_failure_preserved(self):

        def broken():

            raise RuntimeError("PRIVATE_ERROR_DETAILS")

        report = create_report("freshness", broken)

        self.assertEqual(report["status"], "FAILED")

        self.assertEqual(
            report["execution_error"],
            {
                "stage": "collection",
                "error_type": "RuntimeError"
            }
        )

        self.assertNotIn(
            "PRIVATE_ERROR_DETAILS",
            json.dumps(report)
        )

        with tempfile.TemporaryDirectory() as directory:

            path = write_report(report, directory)

            self.assertEqual(
                json.loads(path.read_text()),
                report
            )

    def test_unsupported_evidence_fails_closed(self):

        def collector():

            collected = healthy_collector()
            collected["unsupported"] = object()

            return collected

        report = create_report(
            "freshness", collector
        )

        self.assertEqual(report["status"], "FAILED")

        self.assertEqual(
            report["execution_error"]["stage"],
            "evidence_serialization"
        )

    def test_healthy_report_has_no_alerts(self):

        report = create_report(
            "freshness", healthy_collector
        )

        self.assertEqual(build_alerts(report), [])

    def test_quality_execution_outcomes(self):

        scenarios = [
            ("PASSED", 60, 0, 0, 0),
            ("WARNING", 901, 0, 0, 1),
            ("FAILED", 0, 120, 1, 1)
        ]

        for status, age, future, code, alerts in scenarios:

            with self.subTest(status=status):

                def collector():

                    return {
                        "metrics": {
                            "latest_observation_age_seconds": age,
                            "future_timestamp_seconds": future,
                            "fresh_observation_ratio": 1.0
                        }
                    }

                with tempfile.TemporaryDirectory() as directory:

                    root = Path(directory)

                    with redirect_stdout(io.StringIO()):

                        actual = run_quality(
                            "freshness",
                            collector=collector,
                            report_directory=root / "reports",
                            alert_directory=root / "alerts"
                        )

                    self.assertEqual(actual, code)

                    reports = list(
                        (root / "reports").glob("*.json")
                    )

                    alert_files = list(
                        (root / "alerts").glob("*.json")
                    )

                    self.assertEqual(len(reports), 1)
                    self.assertEqual(len(alert_files), alerts)

                    report = json.loads(
                        reports[0].read_text()
                    )

                    self.assertEqual(
                        report["status"], status
                    )

                    if alerts:

                        alert = json.loads(
                            alert_files[0].read_text()
                        )

                        self.assertEqual(
                            alert["run_id"],
                            report["run_id"]
                        )


if __name__ == "__main__":
    unittest.main()
