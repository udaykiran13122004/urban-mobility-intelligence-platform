from src.settings import load_config, get_data_root
from src.quality.reporting import write_report


def build_alerts(report):

    assessment = report["assessment"] or {}

    alerts = []

    for check in assessment.get("checks", []):

        if check["status"] == "PASSED":
            continue

        severity = (
            "CRITICAL"
            if check["status"] == "ERROR"
            else check["severity"]
        )

        alerts.append({
            "name": check["name"],
            "severity": severity,
            "category": "QUALITY_RULE",
            "metric": check["metric"],
            "actual": check["actual"],
            "threshold": check["threshold"],
            "operator": check["operator"],
            "reason": check["reason"]
        })

    if report["execution_error"] is not None:

        alerts.append({
            "name": "quality_execution_failure",
            "severity": "CRITICAL",
            "category": "EXECUTION_ERROR",
            "details": report["execution_error"]
        })

    return alerts


def publish_alerts(report, directory=None):

    alerts = build_alerts(report)

    if not alerts:
        return None

    if directory is None:

        directory = (
            get_data_root()
            / load_config()["data_quality"]["alerts"]["directory"]
        )

    payload = {
        "schema_version": 1,
        "run_id": report["run_id"],
        "scope": report["scope"],
        "source_month": report["source_month"],
        "status": report["status"],
        "created_at_utc": report["completed_at_utc"],
        "alerts": alerts
    }

    return write_report(payload, directory)
