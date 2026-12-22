# Operations and Recovery Runbook

## Purpose

This runbook describes startup, execution, monitoring,
incident investigation and safe shutdown procedures for
the validated local mobility platform.

The deployment is designed for resource-constrained
local development and is not a production high-availability
environment.

## Environment Preparation

```bash
source .venv/bin/activate

export MOBILITY_DATA_ROOT="/mnt/d/urban-mobility-data"

source infra/airflow/env.sh

python -m pip check
```

Adjust the data root for the local installation.

Installation and initial infrastructure provisioning are
documented in the individual component guides.

Keep PostgreSQL credentials and the Azurite connection string
outside Git. Do not print credential contents into terminal
logs or audit evidence.

## Historical Pipeline

Historical processing requires Azurite and PostgreSQL.

For an existing initialized deployment:

```bash
docker start mobility-azurite

docker compose -f infra/postgres/compose.yml start postgres
```

Verify PostgreSQL readiness:

```bash
docker exec mobility-postgres \
pg_isready -U mobility_admin -d urban_mobility
```

Execute the historical integration DAG:

```bash
"$AIRFLOW_VENV/bin/airflow" dags test \
--conf '{"source_month":"202610"}' \
mobility_historical_pipeline
```

The validated historical months are 202610 and 202611.

This command executes real pipeline tasks. It is not a dry run.

Existing publications should be preserved. Investigate manifest
or reconciliation failures instead of deleting published data.

## Streaming Pipeline

Incremental streaming requires Kafka, PostgreSQL and valid
initialized Spark checkpoints.

```bash
docker compose -f infra/kafka/compose.yml start kafka

docker compose -f infra/postgres/compose.yml start postgres

python -m src.streaming.validate_topics

python -m src.orchestration.streaming_offsets
```

Run one bounded GBFS polling cycle through Airflow:

```bash
"$AIRFLOW_VENV/bin/airflow" dags test \
--conf '{"cycles":1}' \
mobility_streaming_pipeline
```

The command may retrieve new events and publish new availability
revisions.

Verify offset continuity afterward:

```bash
python -m src.orchestration.streaming_offsets \
--require-caught-up
```

Zero lag assumes no concurrent external producer. Kafka retention
limits the available replay horizon.

## Monitoring Procedures

Run historical quality validation:

```bash
python -m src.quality.run_quality \
--scope historical --month 202610
```

Run streaming quality validation:

```bash
python -m src.quality.run_quality --scope streaming
```

Run serving reconciliation:

```bash
python -m src.quality.run_quality \
--scope postgres_historical --month 202610

python -m src.quality.run_quality \
--scope postgres_streaming
```

Run operational monitoring:

```bash
python -m src.quality.run_quality --scope freshness

python -m src.quality.run_quality --scope pipeline_health
```

Persistent quality reports and alerts are written under the
configured data root:

- audit/data_quality/
- audit/data_quality_alerts/

Critical failures and evaluation errors block the quality gate.

Warning-only assessments permit downstream execution and
produce a persistent alert.

## Incident Response

| Incident | Investigation | Response |
|---|---|---|
| Source file missing | Inspect raw archive availability | Restore or download the expected source through documented ingestion |
| Azurite connection failure | Check container state and connection environment | Restore connectivity without exposing credentials |
| Kafka unavailable | Check broker state and topic validation | Restart existing infrastructure |
| Kafka offset unavailable | Inspect committed offsets and broker watermarks | Investigate retention or checkpoint recovery before replay |
| Uncommitted Spark batch | Inspect checkpoint commits and sink evidence | Investigate recovery without deleting checkpoint files |
| Spark memory failure | Inspect available memory and Spark configuration | Stop unrelated services and retry only after investigation |
| Historical manifest mismatch | Inspect source lineage and publication manifest | Block serving until reconciled |
| Duplicate identifiers | Inspect quality report evidence | Investigate ingestion or deduplication |
| PostgreSQL unavailable | Inspect container readiness and logs | Restart existing container without deleting its volume |
| Streaming row mismatch | Compare served records with latest Gold revisions | Investigate revision lineage and publication |
| Freshness warning | Inspect latest observation timestamp | Refresh live ingestion when appropriate |
| CI regression failure | Inspect logs and failed tests | Fix the feature branch before merging |

## Recovery Procedures

GBFS publication recovery can be executed independently:

```bash
python -m src.streaming.run_gbfs --recover-only
```

Run recovery only after reviewing the publication state and
confirming Kafka connectivity.

The historical ingestion, blob publication and selected serving
tasks have targeted retry policies. The GBFS polling and
streaming PostgreSQL publication tasks also have targeted retries.

Spark processing and integrity validation failures require
manual investigation.

Do not mark failed tasks successful merely to bypass dependency
validation or publication quality gates.

Retrying a complete pipeline must account for prior publication
state, available offsets and checkpoint consistency.

## Airflow Maintenance

Verify metadata connectivity and DAG definitions:

```bash
"$AIRFLOW_VENV/bin/airflow" db check

"$AIRFLOW_VENV/bin/airflow" dags list-import-errors --local
```

Start the local Airflow UI when needed:

```bash
(
    source "$AIRFLOW_VENV/bin/activate"
    umask 077
    airflow standalone
)
```

The local UI is available on port 18080.

For memory-constrained integration testing, stop the standalone
Airflow process before executing heavy DAG tests.

The local SQLite metadata database is not a production metadata
storage solution.

## Safe Shutdown

Stop only the infrastructure that is running:

```bash
docker compose -f infra/kafka/compose.yml stop kafka

docker compose -f infra/postgres/compose.yml stop postgres

docker stop mobility-azurite
```

Stop any foreground Airflow services gracefully.

Verify remaining services and available resources:

```bash
docker ps

free -h

df -h
```

Preserve the following operational state:

- Historical raw and processed data.
- Publication manifests and dimension versions.
- GBFS snapshots and publication recovery evidence.
- Kafka volumes.
- Spark checkpoint directories.
- Gold revision files.
- PostgreSQL volumes.
- Airflow metadata.
- Quality reports and alerts.

Avoid destructive volume deletion, checkpoint deletion and
unrestricted Docker pruning.

## Backup and Recovery Limitations

Persistent local storage and validated restart recovery do not
constitute a complete disaster recovery solution.

Production backups, restore drills, off-site retention and
high-availability failover remain future enhancements.

## GitHub Actions Operations

Main branch changes must follow the protected pull request workflow.

1. Create a feature branch.
2. Implement and validate changes.
3. Push the branch and create a pull request.
4. Wait for core regression, Airflow regression and CI validation.
5. Merge only after required checks pass.
6. Verify the subsequent main branch CI/CD execution.

Common inspection commands:

```bash
gh pr checks --watch

gh run list --workflow ci.yml --limit 5
```

For a selected workflow run:

```bash
gh run watch "$CI_RUN_ID" --exit-status

gh run view "$CI_RUN_ID" --log-failed
```

Verify downloaded delivery artifacts using their checksum inventory:

```bash
sha256sum -c SHA256SUMS
```

Confirm the delivery manifest identifies the expected validated
Git commit and workflow run.

The controlled failure experiment established that failed
regression tests block continuous delivery.

Do not bypass branch protection or manually deliver unvalidated
source artifacts.

## Operational Scope

This runbook reflects the local development and validation
environment. Production scheduling, alert routing, managed
secrets, disaster recovery and infrastructure deployment
require additional engineering.
