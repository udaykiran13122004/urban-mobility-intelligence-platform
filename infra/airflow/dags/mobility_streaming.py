from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator


def pipeline_task(task_id, module, arguments="", retries=0):

    return BashOperator(
        task_id=task_id,
        bash_command=f"""
        set -euo pipefail

        cd "$MOBILITY_PROJECT_ROOT"

        "$MOBILITY_PROJECT_PYTHON" -u -m {module} {arguments}
        """,
        env={
            "MOBILITY_GBFS_CYCLES": "{{ params.cycles }}"
        },
        append_env=True,
        retries=retries,
        retry_delay=timedelta(seconds=30),
        do_xcom_push=False,
        skip_on_exit_code=None
    )


with DAG(
    dag_id="mobility_streaming_pipeline",
    description="Incremental GBFS streaming orchestration",
    start_date=datetime(2026, 12, 22, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={
        "owner": "mobility",
        "retries": 0,
        "execution_timeout": timedelta(minutes=30)
    },
    params={
        "cycles": Param(
            1,
            type="integer",
            minimum=1,
            maximum=3
        )
    },
    tags=["mobility", "streaming", "kafka"]
) as dag:

    preflight = pipeline_task(
        "validate_checkpoint_offsets",
        "src.orchestration.streaming_offsets"
    )

    poll = pipeline_task(
        "poll_gbfs_and_publish",
        "src.streaming.run_gbfs",
        '--cycles "$MOBILITY_GBFS_CYCLES"',
        retries=1
    )

    bronze = pipeline_task(
        "streaming_bronze",
        "src.streaming.run_bronze"
    )

    reconcile = pipeline_task(
        "verify_consumed_offsets",
        "src.orchestration.streaming_offsets",
        "--require-caught-up"
    )

    classified = pipeline_task(
        "classify_silver_events",
        "src.streaming.run_silver_classified"
    )

    events = pipeline_task(
        "deduplicate_silver_events",
        "src.streaming.run_silver_events"
    )

    gold = pipeline_task(
        "build_availability_mart",
        "src.streaming.run_availability"
    )

    serve = pipeline_task(
        "publish_streaming_postgres",
        "src.serving.run_availability",
        retries=1
    )

    preflight >> poll >> bronze >> reconcile
    gold_quality = pipeline_task(
        "streaming_quality_gate",
        "src.quality.run_quality",
        "--scope streaming"
    )

    postgres_quality = pipeline_task(
        "postgres_streaming_quality",
        "src.quality.run_quality",
        "--scope postgres_streaming"
    )

    reconcile >> classified >> events >> gold
    gold >> gold_quality >> serve >> postgres_quality
