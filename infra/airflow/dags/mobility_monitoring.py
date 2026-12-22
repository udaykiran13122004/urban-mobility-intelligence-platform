from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


def monitor_task(task_id, scope):

    return BashOperator(
        task_id=task_id,
        bash_command=f"""
        set -euo pipefail

        cd "$MOBILITY_PROJECT_ROOT"

        "$MOBILITY_PROJECT_PYTHON" -u -m \
            src.quality.run_quality --scope {scope}
        """,
        append_env=True,
        do_xcom_push=False,
        skip_on_exit_code=None
    )


with DAG(
    dag_id="mobility_quality_monitoring",
    description="Independent data freshness and pipeline health monitoring",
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
    tags=["mobility", "quality", "monitoring"]
) as dag:

    freshness = monitor_task(
        "validate_streaming_freshness",
        "freshness"
    )

    health = monitor_task(
        "validate_pipeline_health",
        "pipeline_health"
    )
