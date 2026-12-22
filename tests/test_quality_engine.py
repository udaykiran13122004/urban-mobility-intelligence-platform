import unittest

from decimal import Decimal

from src.quality.engine import (
    QualityRule,
    numeric_value,
    load_rules,
    evaluate_rule,
    evaluate_quality
)


def make_rule(**overrides):

    values = {
        "name": "sample_rule",
        "metric": "records",
        "operator": "eq",
        "threshold": 10,
        "severity": "CRITICAL"
    }

    values.update(overrides)

    return values


def make_config(*rules):

    return {
        "data_quality": {
            "rules": {
                "test": list(rules)
            }
        }
    }


class QualityEngineTests(unittest.TestCase):

    def test_numeric_precision(self):

        self.assertEqual(
            numeric_value(Decimal("123.456789")),
            Decimal("123.456789")
        )

        self.assertEqual(
            numeric_value(0.1),
            Decimal("0.1")
        )

    def test_invalid_numeric_values(self):

        for value in [
            True, False, None, "10",
            float("nan"), float("inf"),
            Decimal("NaN")
        ]:

            with self.subTest(value=value):

                with self.assertRaises(ValueError):
                    numeric_value(value)

    def test_supported_operators(self):

        for operator, actual, expected in [
            ("eq", 10, "PASSED"),
            ("eq", 9, "FAILED"),
            ("gte", 11, "PASSED"),
            ("gte", 9, "FAILED"),
            ("lte", 9, "PASSED"),
            ("lte", 11, "FAILED")
        ]:

            with self.subTest(operator=operator, actual=actual):

                rule = QualityRule(
                    **make_rule(operator=operator)
                )

                result = evaluate_rule(
                    rule, {"records": actual}
                )

                self.assertEqual(
                    result["status"], expected
                )

    def test_invalid_rule_configuration(self):

        for overrides in [
            {"name": ""},
            {"metric": " "},
            {"operator": "invalid"},
            {"severity": "invalid"},
            {"threshold": True},
            {"threshold": float("nan")}
        ]:

            with self.subTest(overrides=overrides):

                with self.assertRaises(ValueError):

                    QualityRule(
                        **make_rule(**overrides)
                    )

    def test_duplicate_rule_names(self):

        config = make_config(
            make_rule(),
            make_rule(metric="other")
        )

        with self.assertRaises(ValueError):
            load_rules("test", config)

    def test_empty_rule_configuration(self):

        with self.assertRaises(ValueError):
            load_rules("test", make_config())

    def test_missing_metric(self):

        rule = QualityRule(**make_rule())

        result = evaluate_rule(rule, {})

        self.assertEqual(result["status"], "ERROR")
        self.assertIsNone(result["actual"])

    def test_invalid_metric(self):

        rule = QualityRule(**make_rule())

        result = evaluate_rule(
            rule, {"records": "10"}
        )

        self.assertEqual(result["status"], "ERROR")

    def test_all_checks_pass(self):

        result = evaluate_quality(
            "test",
            {"records": 10},
            make_config(make_rule())
        )

        self.assertEqual(result["status"], "PASSED")

        self.assertEqual(
            result["summary"]["passed_checks"], 1
        )

    def test_warning_failure(self):

        result = evaluate_quality(
            "test",
            {"records": 5},
            make_config(
                make_rule(severity="WARNING")
            )
        )

        self.assertEqual(result["status"], "WARNING")

        self.assertEqual(
            result["summary"]["warning_failures"], 1
        )

    def test_critical_failure(self):

        result = evaluate_quality(
            "test",
            {"records": 5},
            make_config(make_rule())
        )

        self.assertEqual(result["status"], "FAILED")

        self.assertEqual(
            result["summary"]["critical_failures"], 1
        )

    def test_critical_failure_takes_precedence(self):

        result = evaluate_quality(
            "test",
            {"records": 5},
            make_config(
                make_rule(),
                make_rule(
                    name="warning_rule",
                    severity="WARNING"
                )
            )
        )

        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(
            result["summary"]["critical_failures"], 1
        )
        self.assertEqual(
            result["summary"]["warning_failures"], 1
        )

    def test_warning_evaluation_error_fails_closed(self):

        result = evaluate_quality(
            "test",
            {},
            make_config(
                make_rule(severity="WARNING")
            )
        )

        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(
            result["summary"]["evaluation_errors"], 1
        )


if __name__ == "__main__":
    unittest.main()
