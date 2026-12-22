from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="mobility_orchestration_smoke",
    description="Validate mobility pipeline runtime",
    start_date=datetime(2026, 12, 22, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "mobility",
        "retries": 0,
        "execution_timeout": timedelta(minutes=2)
    },
    tags=["mobility", "validation"]
) as dag:

    validate_environment = BashOperator(
        task_id="validate_project_environment",
        bash_command="""
        set -euo pipefail

        cd "$MOBILITY_PROJECT_ROOT"

        test -x "$MOBILITY_PROJECT_PYTHON"

        "$MOBILITY_PROJECT_PYTHON" --version

        "$MOBILITY_PROJECT_PYTHON" -m pip check

        echo "PROJECT ENVIRONMENT: PASSED"
        """
    )

    validate_storage = BashOperator(
        task_id="validate_gold_storage",
        bash_command="""
        set -euo pipefail

        test -d "$MOBILITY_DATA_ROOT/gold/publications"

        test -d "$MOBILITY_DATA_ROOT/gold/dimensions"

        test -d "$MOBILITY_DATA_ROOT/gold/streaming/station_availability"

        echo "GOLD STORAGE: PASSED"
        """
    )

    validate_environment >> validate_storage
