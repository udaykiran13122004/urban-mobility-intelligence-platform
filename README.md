# Urban Mobility Intelligence Platform

[![Mobility Platform CI](https://github.com/udaykiran13122004/urban-mobility-intelligence-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/udaykiran13122004/urban-mobility-intelligence-platform/actions/workflows/ci.yml)

An end-to-end data engineering platform for historical bicycle
trip analytics and incremental station availability monitoring
using Citi Bike historical data and live GBFS feeds.

The platform integrates batch processing, event streaming,
dimensional modeling, analytical serving, orchestration,
data quality monitoring and protected continuous delivery.

Implemented and validated locally using WSL2, with automated
regression testing and continuous delivery on GitHub Actions.

## Project Highlights

| Metric | Validated result |
|---|---:|
| Historical trips processed | 8,818,083 |
| Unique streaming events | 32,773 |
| Station-window records | 15,126 |
| Status observations | 20,168 |
| Data quality rules | 38 |
| Final data reconciliation checks passed | 47 |
| Airflow DAGs | 6 |
| Defined Airflow tasks | 26 |
| Automated tests passed | 188 |
| Kafka consumer offset lag at validation | 0 |
| Streaming Gold and checkpoint files preserved | 3,053 |
| PostgreSQL database size | 768 MB |

## Business Objectives

The platform supports analytical exploration of:

- Daily and hourly bicycle demand.
- Station performance and mobility patterns.
- Route demand and destination analysis.
- Membership and bicycle-type demand.
- Station availability and bike or dock shortage observations.
- Data freshness and pipeline operational health.

## System Architecture

```mermaid
flowchart LR
    A["Citi Bike historical ZIP files"] --> B["Python batch ingestion"]
    B --> C["Local Bronze data"]
    C --> D["Spark batch processing"]
    C --> E["Azure Blob via Azurite"]

    F["Live GBFS feeds"] --> G["Kafka"]
    G --> H["Spark Structured Streaming"]

    D --> I["Historical Silver and Gold"]
    H --> J["Streaming Silver and Gold"]

    I --> K["Data quality gates"]
    J --> K

    K --> L["PostgreSQL analytical serving"]
    L --> M["SQL analytics"]

    N["Apache Airflow"] -.-> B
    N -.-> D
    N -.-> H
    N -.-> K

    O["GitHub Actions CI/CD"] -.-> N
    O -.-> D
    O -.-> H
```

See the [implemented system architecture](docs/system_architecture.md)
for detailed batch, streaming, orchestration and CI/CD diagrams.

## Technology Stack

| Technology | Responsibility |
|---|---|
| Python 3.14 | Ingestion, validation and orchestration utilities |
| Apache Spark 4.1 | Batch transformations and stateful streaming |
| Apache Kafka | Durable event transport and offset tracking |
| Azure Blob / Azurite | Object storage integration and local validation |
| PostgreSQL 17 | Analytical dimensions, marts and availability serving |
| Apache Airflow 3.4 | Dependency-aware pipeline orchestration |
| Docker | Local infrastructure isolation |
| GitHub Actions | Regression testing and validated source delivery |
| Parquet | Columnar storage for processed analytical datasets |
| SQL | Analytical queries and serving reconciliation |

## Core Engineering Features

- Configuration-driven historical and streaming ingestion.
- Bronze, Silver and Gold data processing layers.
- Source-month lineage and publication manifests.
- Dimensional modeling and analytical marts.
- Deterministic event identity and stateful deduplication.
- Persistent Spark checkpoints and Kafka offset reconciliation.
- Versioned streaming availability revisions.
- Transactional historical publication and revision-aware upserts.
- Severity-aware quality gates and persistent JSON alerts.
- Controlled retry, failure propagation and recovery validation.
- Protected pull requests and automated regression testing.
- Verified source archives with SHA-256 integrity and commit provenance.

## Performance Engineering

PostgreSQL query-specific index optimization produced the
following measured median execution-time improvements:

| Query | Before | After | Latency reduction |
|---|---:|---:|---:|
| Top routes | 551.233 ms | 0.378 ms | 99.93% |
| Inbound routes | 17.838 ms | 0.220 ms | 98.77% |

Before-and-after query result checksums remained identical.

Additional final local benchmarks measured median client
query latency:

| Query | Median latency |
|---|---:|
| Historical monthly publications | 1.138 ms |
| Historical daily mart count | 1.262 ms |
| Historical route mart count | 106.604 ms |
| Streaming availability summary | 4.895 ms |

These are measured local query results, not production-scale
concurrency or throughput guarantees.

## Reliability and Validation

The final integration checks verified:

- Historical trip reconciliation across two publication months.
- Streaming event identity and station-window consistency.
- Complete PostgreSQL streaming row reconciliation.
- Zero Kafka offset lag at the validation checkpoint.
- Preservation of historical baseline files.
- Preservation of 3,053 streaming Gold and checkpoint files.
- Successful Airflow task execution and metadata integrity.
- Detection and persistence of an expected freshness warning.

The automated CI workflow executes 180 core regression
tests and eight independent Airflow structural tests.

A controlled regression failure demonstrated that unsuccessful
tests prevent continuous delivery.

Main branch protection requires pull requests and successful
CI validation, with force pushes and branch deletion blocked.

For detailed evidence, see the
[final integration and validation report](docs/final_validation.md).

## Getting Started

The validated local deployment uses Python, Java, Docker,
PostgreSQL, Kafka and a separate Airflow virtual environment.

```bash
git clone https://github.com/udaykiran13122004/urban-mobility-intelligence-platform.git

cd urban-mobility-intelligence-platform

python3.14 -m venv .venv

source .venv/bin/activate

python -m pip install -r requirements.txt
```

Configure a suitable local data root, infrastructure services
and private credential files using the component documentation.

Data files, checkpoint state and local credentials are not
distributed through the Git repository.

See the [operations and recovery runbook](docs/operations_runbook.md)
for initialized environment startup, bounded pipeline execution,
monitoring and safe shutdown.

## Automated Testing

Run the project regression suite:

```bash
python -m unittest discover -s tests -v
```

To include PostgreSQL integration tests, first initialize the
database and configure credentials using the serving guide.

```bash
MOBILITY_POSTGRES_INTEGRATION=1 \
python -m unittest discover -s tests -v
```

Airflow structure tests use the independent Airflow environment:

```bash
source infra/airflow/env.sh

"$AIRFLOW_VENV/bin/python" -m unittest discover \
-s infra/airflow/tests -v
```

The verified combined count of 188 includes PostgreSQL
integration tests.

## Technical Documentation

| Document | Description |
|---|---|
| [System architecture](docs/system_architecture.md) | Implemented processing and control architecture |
| [Data contracts](docs/data_contracts.md) | Source and data definitions |
| [Batch ingestion](docs/batch_ingestion.md) | Historical archive ingestion and auditing |
| [Blob storage](docs/blob_storage.md) | Azure Blob integration using Azurite |
| [Spark batch processing](docs/spark_batch_processing.md) | Silver data transformation |
| [Gold data model](docs/gold_data_model.md) | Dimensions, facts and analytical marts |
| [Kafka infrastructure](docs/kafka_infrastructure.md) | Broker setup, configuration and recovery |
| [GBFS streaming](docs/gbfs_streaming.md) | Incremental live event ingestion |
| [Spark Structured Streaming](docs/spark_structured_streaming.md) | Stateful streaming and checkpoint recovery |
| [PostgreSQL serving](docs/postgres_serving.md) | Transactional serving and query optimization |
| [Airflow orchestration](docs/airflow_orchestration.md) | Dependency-aware pipeline execution |
| [Data quality monitoring](docs/data_quality_monitoring.md) | Rules, alerts and quality gates |
| [GitHub Actions CI/CD](docs/github_actions_ci_cd.md) | Automated validation and source delivery |
| [Operations runbook](docs/operations_runbook.md) | Startup, diagnosis, recovery and safe shutdown |
| [Final validation](docs/final_validation.md) | Consolidated integration and benchmark evidence |
| [Milestone history](docs/milestone_history.md) | Original development and validation record |

## Deployment Scope and Future Enhancements

This project demonstrates production-oriented engineering
practices in a validated local development deployment.

The current implementation uses local Spark, Docker-hosted
infrastructure, Azurite and SQLite-backed Airflow metadata.

Future enhancements include:

- Managed cloud infrastructure and object storage.
- Distributed Spark execution and workload scaling.
- Production Airflow scheduling and metadata storage.
- High-availability Kafka and PostgreSQL infrastructure.
- External alert routing and centralized observability.
- Disaster recovery backup and restoration procedures.

Continuous delivery packages validated source code. It does
not automatically deploy a production environment.

## Releases and Evidence

- [GitHub Actions executions](https://github.com/udaykiran13122004/urban-mobility-intelligence-platform/actions)
- [Project releases](https://github.com/udaykiran13122004/urban-mobility-intelligence-platform/releases)
- [Protected CI/CD integration](https://github.com/udaykiran13122004/urban-mobility-intelligence-platform/pull/1)

## Author

**Uday Kiran**

Independent data engineering portfolio project.

[GitHub profile](https://github.com/udaykiran13122004)
