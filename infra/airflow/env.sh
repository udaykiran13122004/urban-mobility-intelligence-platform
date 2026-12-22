#!/usr/bin/env bash

export MOBILITY_PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"

export MOBILITY_PROJECT_PYTHON="$MOBILITY_PROJECT_ROOT/.venv/bin/python"

export MOBILITY_DATA_ROOT="${MOBILITY_DATA_ROOT:-/mnt/d/urban-mobility-data}"

export AIRFLOW_VENV="${AIRFLOW_VENV:-$HOME/.venvs/urban-mobility-airflow}"

export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.local/share/urban-mobility-airflow}"

export AIRFLOW__CORE__DAGS_FOLDER="$MOBILITY_PROJECT_ROOT/infra/airflow/dags"

export AIRFLOW__CORE__EXECUTOR=LocalExecutor

export AIRFLOW__CORE__LOAD_EXAMPLES=False

export AIRFLOW__CORE__PARALLELISM=1

export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1

export AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG=1

export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True

export AIRFLOW__CORE__DEFAULT_POOL_TASK_SLOT_COUNT=1

export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1

export AIRFLOW__CORE__DEFAULT_TIMEZONE=utc

export AIRFLOW__API__WORKERS=1

export AIRFLOW__API__HOST=127.0.0.1

export AIRFLOW__API__PORT=18080

export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://127.0.0.1:18080/execution/

export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"

export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS="admin:admin"

# Local Azure storage connection configuration
if [ -z "${AZURE_STORAGE_CONNECTION_STRING:-}" ] && \
   [ -s "$AIRFLOW_HOME/azurite_connection_string" ]; then

    export AZURE_STORAGE_CONNECTION_STRING="$(cat "$AIRFLOW_HOME/azurite_connection_string")"

fi
