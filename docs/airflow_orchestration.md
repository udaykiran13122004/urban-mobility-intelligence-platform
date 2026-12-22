# Apache Airflow Orchestration

## Objective

Orchestrate historical batch processing and incremental
GBFS streaming through dependency-aware Airflow DAGs.

## Runtime

- Apache Airflow 3.4.1
- Python 3.14.4
- Dedicated Airflow virtual environment
- LocalExecutor
- SQLite metadata database for local development
- UTC timezone
- Local API and UI on port 18080
- Single-task execution concurrency
- Manual DAG triggering
- Catchup disabled for data pipelines

## DAGs

| DAG | Tasks | Purpose |
|---|---:|---|
| mobility_orchestration_smoke | 2 | Environment validation |
| mobility_historical_pipeline | 7 | Historical batch orchestration |
| mobility_streaming_pipeline | 8 | Incremental streaming orchestration |
| mobility_failure_recovery | 2 | Controlled failure validation |

## Historical Pipeline

Source validation -> Batch ingestion -> Azure Blob
publication -> Spark Silver -> Gold modeling ->
PostgreSQL publication -> PostgreSQL reconciliation.

Historical publications retain existing manifest
and dimension-version validation.

## Streaming Pipeline

Checkpoint validation -> GBFS polling -> Kafka Bronze ->
Offset reconciliation -> Classified Silver ->
Deduplicated Silver -> Gold availability ->
PostgreSQL publication.

Kafka offset validation rejects unavailable offsets
and unresolved checkpoint batches.

## Failure Recovery

Historical ingestion, blob publication and PostgreSQL
publication allow one retry after 30 seconds.

Streaming GBFS polling and PostgreSQL publication
also allow one retry after 30 seconds.

Spark processing and integrity validation tasks
require manual investigation after failure.

A controlled recovery DAG validates successful retries
and downstream task blocking after permanent failure.

## Validated Results

| Metric | Result |
|---|---:|
| Airflow DAGs | 4 |
| Total defined tasks | 19 |
| Historical pipeline tasks passed | 7 |
| Streaming pipeline tasks passed | 8 |
| Historical source trips | 8,818,083 |
| New live GBFS events | 5,042 |
| Total unique streaming events | 27,731 |
| Station-window records | 12,605 |
| Status observations | 17,647 |
| Fresh observations | 17,118 |
| Bike shortages | 1,243 |
| Dock shortages | 882 |
| Existing Gold files preserved | 457 |
| Gold revision batches | 18 |
| Kafka offset lag | 0 |
| Gold reconciliation differences | 0 |
| Project regression tests passed | 148 |
| Airflow DAG tests passed | 6 |
| Combined automated tests passed | 154 |

## Installation

Use a separate Airflow environment with Python 3.14.

```bash
source infra/airflow/env.sh

mkdir -p "$AIRFLOW_HOME"
chmod 700 "$AIRFLOW_HOME"

python3.14 -m venv "$AIRFLOW_VENV"

curl -fsSL \
https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.14.txt \
-o "$AIRFLOW_HOME/constraints-3.4.1-3.14.txt"

"$AIRFLOW_VENV/bin/python" -m pip install \
-r infra/airflow/requirements.txt \
--constraint "$AIRFLOW_HOME/constraints-3.4.1-3.14.txt"
```

Initialize the metadata database:

```bash
"$AIRFLOW_VENV/bin/airflow" db migrate
"$AIRFLOW_VENV/bin/airflow" db check
```

Start the local Airflow services:

```bash
(
    source "$AIRFLOW_VENV/bin/activate"
    umask 077
    airflow standalone
)
```

The UI is available at http://localhost:18080.

Start the relevant infrastructure before executing
each data pipeline.

Keep PostgreSQL credentials and the local Azurite
connection string outside version control.

## Testing

Main project regression with PostgreSQL integration:

```bash
MOBILITY_POSTGRES_INTEGRATION=1 \
python -m unittest discover -s tests -v
```

Airflow DAG structure tests:

```bash
"$AIRFLOW_VENV/bin/python" -m unittest discover \
-s infra/airflow/tests -v
```

## Known Operational Limitations

- Single-node local development deployment.
- SQLite metadata storage, not a production metadata database.
- Data pipelines are manually triggered.
- Historical and streaming integration runs were validated
  using local Airflow DAG test execution.
- Smoke and failure recovery DAGs were validated through
  the running Airflow scheduler.
- Targeted retry policies were subsequently verified by
  structural tests, not individual pipeline fault injection.
- Kafka historical replay is bounded by retention.
- Offset inspection depends on the Spark checkpoint format.
- Unresolved checkpoint batches require investigation.
- Zero-lag validation assumes no concurrent external producer.
- SQLite asynchronous connection cleanup errors
  (MissingGreenlet) were observed after successful DAG tests.
  Persisted task states and database integrity were verified.
- Spark socket resource and checkpoint checksum warnings
  remain known limitations.
- Airflow is stopped before heavy regression testing
  to conserve WSL memory.

Production deployment and operational hardening remain
future work.

## Pipeline Execution

Activate the project environment and load Airflow settings:

```bash
source .venv/bin/activate
source infra/airflow/env.sh
```

Historical execution requires Azurite and PostgreSQL.

Streaming execution requires Kafka and PostgreSQL,
existing initialized checkpoints and available offsets.

The local Azurite connection string can be stored in
the private file `$AIRFLOW_HOME/azurite_connection_string`
with file permissions set to 600.

For resource-constrained local execution, stop Airflow
standalone before running the integration commands.

Historical integration:

```bash
"$AIRFLOW_VENV/bin/airflow" dags test \
--conf '{"source_month":"202610"}' \
mobility_historical_pipeline
```

Streaming integration:

```bash
"$AIRFLOW_VENV/bin/airflow" dags test \
--conf '{"cycles":1}' \
mobility_streaming_pipeline
```

These commands execute real pipeline tasks and may
publish data. They are not dry runs.

Preserve existing Kafka volumes, Spark checkpoints,
Gold publications and PostgreSQL data.
