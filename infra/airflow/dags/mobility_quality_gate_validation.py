from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="mobility_quality_gate_validation",
    description="Controlled warning and critical quality gate testing",
    start_date=datetime(2026, 12, 22, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "mobility",
        "retries": 0,
        "execution_timeout": timedelta(minutes=5)
    },
    params={
        "mode": Param(
            "warning",
            type="string",
            enum=["warning", "critical"]
        )
    },
    tags=["mobility", "quality", "validation"]
) as dag:

    quality_gate = BashOperator(
        task_id="controlled_quality_gate",
        bash_command="""
set -euo pipefail

cd "$MOBILITY_PROJECT_ROOT"

"$MOBILITY_PROJECT_PYTHON" -u - <<'PY'
import os
import json
import tempfile
from pathlib import Path

from src.quality.run_quality import run_quality

mode = os.environ["MOBILITY_QUALITY_PROBE_MODE"]

assert mode in {"warning", "critical"}

def collect():
    return {
        "metrics": {
            "latest_observation_age_seconds":
                901 if mode == "warning" else 0,
            "future_timestamp_seconds":
                120 if mode == "critical" else 0,
            "fresh_observation_ratio": 1.0
        }
    }

with tempfile.TemporaryDirectory() as directory:

    root = Path(directory)

    code = run_quality(
        "freshness",
        collector=collect,
        report_directory=root / "reports",
        alert_directory=root / "alerts"
    )

    reports = list((root / "reports").glob("*.json"))
    alerts = list((root / "alerts").glob("*.json"))

    assert len(reports) == 1
    assert len(alerts) == 1

    report = json.loads(reports[0].read_text())

    expected = "WARNING" if mode == "warning" else "FAILED"

    assert report["status"] == expected
    assert report["execution_error"] is None

    assert code == (0 if mode == "warning" else 1)

    print("Controlled scenario:", mode)
    print("Quality status:", report["status"])
    print("Report generated: YES")
    print("Alert generated: YES")
    print("Quality exit code:", code)
    print("CONTROLLED QUALITY PROBE: PASSED")

raise SystemExit(code)
PY
""",
        env={
            "MOBILITY_QUALITY_PROBE_MODE": "{{ params.mode }}"
        },
        append_env=True,
        do_xcom_push=False,
        skip_on_exit_code=None
    )

    downstream = BashOperator(
        task_id="validate_downstream_execution",
        bash_command='echo "DOWNSTREAM EXECUTION PERMITTED"',
        do_xcom_push=False
    )

    quality_gate >> downstream
