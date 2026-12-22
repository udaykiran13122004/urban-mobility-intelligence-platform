from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG, Param
from airflow.providers.standard.operators.bash import BashOperator


MONTH_ENV = {
    "MOBILITY_SOURCE_MONTH": "{{ params.source_month }}"
}


def pipeline_task(task_id, module, retries=0, arguments=""):

    return BashOperator(
        task_id=task_id,
        bash_command=f"""
        set -euo pipefail

        cd "$MOBILITY_PROJECT_ROOT"

        echo "Processing month: $MOBILITY_SOURCE_MONTH"

        "$MOBILITY_PROJECT_PYTHON" -u -m {module} {arguments} \
            --month "$MOBILITY_SOURCE_MONTH"
        """,
        env=MONTH_ENV,
        append_env=True,
        retries=retries,
        retry_delay=timedelta(seconds=30),
        do_xcom_push=False,
        skip_on_exit_code=None
    )


with DAG(
    dag_id="mobility_historical_pipeline",
    description="Historical Citi Bike analytical pipeline",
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
        "source_month": Param(
            "202610",
            type="string",
            enum=["202610", "202611"],
            description="Historical publication month"
        )
    },
    tags=["mobility", "historical", "batch"]
) as dag:

    preflight = BashOperator(
        task_id="validate_source",
        bash_command="""
        set -euo pipefail

        test -x "$MOBILITY_PROJECT_PYTHON"

        case "$MOBILITY_SOURCE_MONTH" in
            202610|202611) ;;
            *) exit 1 ;;
        esac

        test -f \
        "$MOBILITY_DATA_ROOT/raw/trips/${MOBILITY_SOURCE_MONTH}-citibike-tripdata.zip"

        echo "HISTORICAL PREFLIGHT: PASSED"
        """,
        env=MONTH_ENV,
        append_env=True,
        do_xcom_push=False
    )

    ingest = pipeline_task(
        "batch_ingestion",
        "src.ingestion.run_batch",
        retries=1
    )

    upload = pipeline_task(
        "azure_blob_publication",
        "src.storage.upload_month",
        retries=1
    )

    silver = pipeline_task(
        "spark_silver_processing",
        "src.processing.run_silver"
    )

    gold = pipeline_task(
        "gold_dimensional_modeling",
        "src.modeling.run_gold"
    )

    serve = pipeline_task(
        "postgresql_publication",
        "src.serving.run_historical",
        retries=1
    )

    verify = pipeline_task(
        "postgresql_reconciliation",
        "src.quality.run_quality",
        arguments="--scope postgres_historical"
    )

    gold_quality = pipeline_task(
        "historical_quality_gate",
        "src.quality.run_quality",
        arguments="--scope historical"
    )

    preflight >> ingest >> upload >> silver >> gold
    gold >> gold_quality >> serve >> verify
