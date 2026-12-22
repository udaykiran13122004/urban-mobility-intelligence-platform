from dataclasses import dataclass
from decimal import Decimal
from operator import eq, ge, le

from src.settings import load_config


OPERATORS = {
    "eq": eq,
    "gte": ge,
    "lte": le
}

SEVERITIES = {
    "CRITICAL",
    "WARNING"
}


def numeric_value(value):

    if type(value) not in (int, float, Decimal):
        raise ValueError("Expected numeric metric")

    result = Decimal(str(value))

    if not result.is_finite():
        raise ValueError("Non-finite numeric metric")

    return result


def json_value(value):

    if isinstance(value, Decimal):
        return str(value)

    return value


@dataclass(frozen=True)
class QualityRule:

    name: str
    metric: str
    operator: str
    threshold: int | float
    severity: str

    def __post_init__(self):

        for field in (self.name, self.metric):

            if not isinstance(field, str) or not field.strip():
                raise ValueError("Invalid rule name or metric")

        if self.operator not in OPERATORS:
            raise ValueError("Unsupported quality operator")

        if self.severity not in SEVERITIES:
            raise ValueError("Unsupported quality severity")

        numeric_value(self.threshold)


def load_rules(scope, config=None):

    if config is None:
        config = load_config()

    entries = config["data_quality"]["rules"][scope]

    if not isinstance(entries, list) or not entries:
        raise ValueError("Quality rule set must not be empty")

    rules = [
        QualityRule(**entry)
        for entry in entries
    ]

    names = [rule.name for rule in rules]

    if len(names) != len(set(names)):
        raise ValueError("Duplicate quality rule names")

    return rules


def evaluate_rule(rule, metrics):

    result = {
        "name": rule.name,
        "metric": rule.metric,
        "operator": rule.operator,
        "threshold": json_value(rule.threshold),
        "severity": rule.severity,
        "actual": None,
        "status": None,
        "reason": None
    }

    if rule.metric not in metrics:

        result["status"] = "ERROR"
        result["reason"] = "Metric unavailable"

        return result

    actual = metrics[rule.metric]

    try:

        observed = numeric_value(actual)
        expected = numeric_value(rule.threshold)

    except ValueError as error:

        result["status"] = "ERROR"
        result["reason"] = str(error)

        return result

    result["actual"] = json_value(actual)

    passed = OPERATORS[rule.operator](
        observed, expected
    )

    result["status"] = (
        "PASSED" if passed else "FAILED"
    )

    if not passed:
        result["reason"] = "Quality threshold violated"

    return result


def evaluate_quality(scope, metrics, config=None):

    rules = load_rules(scope, config)

    checks = [
        evaluate_rule(rule, metrics)
        for rule in rules
    ]

    errors = sum(
        check["status"] == "ERROR"
        for check in checks
    )

    critical = sum(
        check["status"] == "FAILED"
        and check["severity"] == "CRITICAL"
        for check in checks
    )

    warnings = sum(
        check["status"] == "FAILED"
        and check["severity"] == "WARNING"
        for check in checks
    )

    passed = sum(
        check["status"] == "PASSED"
        for check in checks
    )

    if errors or critical:
        status = "FAILED"

    elif warnings:
        status = "WARNING"

    else:
        status = "PASSED"

    return {
        "scope": scope,
        "status": status,
        "summary": {
            "total_checks": len(checks),
            "passed_checks": passed,
            "critical_failures": critical,
            "warning_failures": warnings,
            "evaluation_errors": errors
        },
        "checks": checks
    }
