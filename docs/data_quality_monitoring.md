# Data Quality and Pipeline Monitoring

## Objective

Provide configuration-driven data validation, publication
quality gates, operational monitoring, persistent reports
and severity-aware alerts for the mobility platform.

## Quality Architecture

Quality rules are configured in config/sources.toml.

The rule engine supports equality, minimum and maximum
thresholds with CRITICAL and WARNING severity levels.

| Quality scope | Rules |
|---|---:|
| Historical | 11 |
| Streaming | 9 |
| PostgreSQL historical | 5 |
| PostgreSQL streaming | 6 |
| Freshness | 3 |
| Pipeline health | 4 |
| Total | 38 |

Missing, invalid and non-finite metrics fail closed.

Critical failures and evaluation errors produce exit code 1.
Successful assessments and warning-only assessments produce
exit code 0.

## Historical Quality

Historical validation checks Silver and Gold record counts,
ride identifier uniqueness, identifier reconciliation,
source-month consistency and manifest integrity.

PostgreSQL historical validation checks publication lineage,
analytical table completeness, row counts and business
metric reconciliation.

## Streaming Quality

Streaming validation checks event identity uniqueness,
Bronze-to-Silver counts, station-window key validity,
availability aggregation reconciliation and revision integrity.

PostgreSQL streaming validation compares complete ordered
station-window rows against the latest Gold availability
records and checks streaming query lineage.

## Operational Monitoring

Freshness monitoring evaluates:

- Latest observation age: maximum 900 seconds, WARNING.
- Future timestamp difference: maximum 60 seconds, CRITICAL.
- Fresh observation ratio: minimum 0.90, WARNING.

Pipeline health monitoring checks load audit availability,
latest unresolved failures, missing audit scopes and
RUNNING executions older than 3600 seconds.

## Reports and Alerts

Persistent JSON reports are written under:

    audit/data_quality/

Alert records are written under:

    audit/data_quality_alerts/

Reports include unique run identifiers, UTC timestamps,
execution duration, rule results and collected evidence.

Collector failures produce sanitized execution error
details without exposing raw exception messages.

Reports and alerts share the same run identifier.
Warning and critical failures generate local alert files.

Report publication uses temporary files, fsync and
same-directory replacement.

## Airflow Quality Gates

The historical DAG validates Gold before PostgreSQL
publication and performs quality reconciliation afterward.

The streaming DAG validates Gold availability before
PostgreSQL publication and compares served records afterward.

The independent monitoring DAG validates freshness and
pipeline health.

A dedicated controlled validation DAG demonstrates that
warning-only results permit downstream execution, while
critical failures block downstream execution.

The platform contains six DAGs and 26 defined tasks.

## Execution

Activate the project environment:

    source .venv/bin/activate
    source infra/airflow/env.sh

Historical quality:

    python -m src.quality.run_quality --scope historical --month 202610
    python -m src.quality.run_quality --scope historical --month 202611

Streaming quality:

    python -m src.quality.run_quality --scope streaming

PostgreSQL quality:

    python -m src.quality.run_quality --scope postgres_historical --month 202610
    python -m src.quality.run_quality --scope postgres_historical --month 202611
    python -m src.quality.run_quality --scope postgres_streaming

Operational monitoring:

    python -m src.quality.run_quality --scope freshness
    python -m src.quality.run_quality --scope pipeline_health

Controlled validation:

    "$AIRFLOW_VENV/bin/airflow" dags test --conf '{"mode":"warning"}' mobility_quality_gate_validation

    "$AIRFLOW_VENV/bin/airflow" dags test --conf '{"mode":"critical"}' mobility_quality_gate_validation

The controlled critical scenario intentionally fails.

## Validated Results

| Metric | Result |
|---|---:|
| Quality scopes | 6 |
| Quality rules | 38 |
| Airflow DAGs | 6 |
| Airflow tasks | 26 |
| Historical trips | 8,818,083 |
| Verified historical analytical records | 1,375,859 |
| Historical quality checks across two months | 22 |
| PostgreSQL historical quality checks | 10 |
| Streaming quality checks | 9 |
| PostgreSQL streaming quality checks | 6 |
| New live streaming events | 5,042 |
| Total unique streaming events | 32,773 |
| Station-window records | 15,126 |
| Status observations | 20,168 |
| Fresh observations | 19,564 |
| Bike shortage observations | 1,396 |
| Dock shortage observations | 1,001 |
| PostgreSQL streaming row mismatches | 0 |
| Existing Gold files preserved | 597 |
| Kafka offset lag | 0 |
| Warning propagation | Passed |
| Critical failure blocking | Passed |
| Quality-specific unit tests | 32 |
| Project regression tests | 180 |
| Airflow structural tests | 8 |
| Combined automated tests passed | 188 |

Historical and streaming quality gates were validated
through local Airflow DAG test executions.

Freshness monitoring previously produced a warning
when live ingestion was stopped. Monitoring results
are time-dependent.

## Automated Testing

Quality-specific tests:

    python -m unittest discover -s tests -p "test_quality_*.py" -v

Full project regression:

    MOBILITY_POSTGRES_INTEGRATION=1 python -m unittest discover -s tests -v

Airflow structural tests:

    "$AIRFLOW_VENV/bin/python" -m unittest discover -s infra/airflow/tests -v

## Operational Limitations

- Single-node local development deployment.
- Monitoring DAGs are manually triggered.
- Reports and alerts are local JSON files.
- External alert delivery is not implemented.
- Quality gates do not roll back existing Gold files.
- Post-publication validation does not automatically
  reverse committed PostgreSQL loads.
- Cross-system validation is not a distributed transaction.
- Historical PostgreSQL checks verify lineage, counts
  and business totals rather than every individual value.
- Strict streaming reconciliation may expose watermark
  and late-event differences.
- Airflow SQLite connection cleanup exceptions remain
  a known limitation. Persisted task states and
  database integrity were independently validated.

Production operational hardening remains future work.
