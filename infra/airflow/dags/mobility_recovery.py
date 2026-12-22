from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="mobility_failure_recovery",
    description="Controlled retry and failure propagation tests",
    start_date=datetime(2026, 12, 22, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    params={
        "mode": Param(
            "recoverable",
            type="string",
            enum=["recoverable", "permanent"]
        )
    },
    tags=["mobility", "recovery", "validation"]
) as dag:

    controlled_failure = BashOperator(
        task_id="controlled_failure",
        retries=1,
        retry_delay=timedelta(seconds=10),
        execution_timeout=timedelta(minutes=2),
        env={
            "TEST_MODE": "{{ params.mode }}",
            "ATTEMPT": "{{ ti.try_number }}"
        },
        append_env=True,
        skip_on_exit_code=None,
        bash_command="""
        set -euo pipefail

        echo "Mode: $TEST_MODE"
        echo "Attempt: $ATTEMPT"

        if [ "$TEST_MODE" = "permanent" ]; then
            echo "INTENTIONAL PERMANENT FAILURE"
            exit 1
        fi

        if [ "$ATTEMPT" = "1" ]; then
            echo "INTENTIONAL TRANSIENT FAILURE"
            exit 1
        fi

        echo "AUTOMATIC RETRY RECOVERY: PASSED"
        """
    )

    downstream = BashOperator(
        task_id="validate_downstream_execution",
        bash_command="echo 'DOWNSTREAM EXECUTION: PASSED'",
        retries=0
    )

    controlled_failure >> downstream
