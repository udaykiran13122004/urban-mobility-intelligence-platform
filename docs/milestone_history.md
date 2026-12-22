# Project Development History

This document preserves the original milestone-by-milestone development record. Metrics are historical validation snapshots, not necessarily the latest dataset totals.

# Urban Mobility Intelligence Platform

[![Mobility Platform CI](https://github.com/udaykiran13122004/urban-mobility-intelligence-platform/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/udaykiran13122004/urban-mobility-intelligence-platform/actions/workflows/ci.yml)

A cloud-based batch and near-real-time streaming data
engineering portfolio project for urban mobility analytics.

## Project Objective

Build a reliable data engineering platform that integrates
historical bicycle trip records and live station availability
data to support urban mobility analysis.

## Planned Technology Stack

- Microsoft Azure
- Azure Data Lake Storage Gen2
- Apache Kafka
- Apache Airflow
- Apache Spark
- Spark Structured Streaming
- Python
- SQL
- PostgreSQL
- Docker
- GitHub Actions

## Data Source

Citi Bike public historical trip data and GBFS station feeds.

https://citibikenyc.com/system-data

## Project Status

Under active development.

- Milestone 1: Environment and repository setup — Completed
- Milestone 2: Source discovery, profiling and architecture — Completed
- Milestone 3: Historical batch ingestion and auditing — Completed
- Milestone 4: Azure Blob Storage integration using Azurite — Completed (local validation)
- Milestone 5: Apache Spark batch processing — Completed
- Milestone 6: Dimensional modeling and analytical marts — Completed
- Milestone 7: Kafka infrastructure, recovery and automated testing — Completed
- Milestone 8: Real-time GBFS ingestion, Kafka publication and recovery — Completed
- Milestone 9: Spark Structured Streaming – Completed
- Milestone 10: PostgreSQL analytical serving layer – Completed
- Milestone 11: Apache Airflow orchestration – Completed (local validation)
- Milestone 12: Data quality and monitoring – Completed (local validation)
- Milestone 13: GitHub Actions CI/CD – Completed (GitHub-hosted validation)

### Validated Project Metrics

| Metric | Result |
|---|---:|
| Historical trip records | 8,818,083 |
| Source months | 2 |
| Historical CSV files | 8 |
| GBFS stations in profiled snapshot | 2,521 |
| Historical files verified in Blob Storage | 12 |
| Historical records reconciled in Blob Storage | 8,818,083 |
| Silver records independently reconciled | 8,818,083 |
| Globally unique Silver ride IDs | 8,818,083 |
| Silver records with quality warnings | 40,852 |
| Gold fact records independently reconciled | 8,818,083 |
| Unique historical stations | 2,472 |
| Historical station-to-GBFS mapping coverage | 99.15% |
| Gold analytical marts | 6 |
| Automated tests passed | 188 |

The current ingestion and storage implementation has been
validated using the local filesystem and Azurite Blob Storage.

Actual Azure cloud deployment and ADLS Gen2 integration
remain future enhancements.

### Technical Documentation

- [Platform Architecture](architecture.md)
- [Data Contracts](data_contracts.md)
- [Historical Batch Ingestion](batch_ingestion.md)
- [Azure Blob Storage Integration](blob_storage.md)
- [Apache Spark Batch Processing](spark_batch_processing.md)
- [Gold Dimensional Model and Analytical Marts](gold_data_model.md)
- [Kafka Infrastructure](kafka_infrastructure.md)
- [Real-Time GBFS Streaming Pipeline](gbfs_streaming.md)


### Live Streaming Validation

| Metric | Validated result |
|---|---:|
| GBFS stations | 2,521 |
| Kafka GBFS events independently verified | 17,647 |
| Successfully verified publications | 7 |
| Recovered events | 2,521 |
| Source-to-Kafka reconciliation difference | 0 |
| Initial snapshot storage reduction | 89.52% |
| Project regression tests passed | 111 |

The real-time ingestion pipeline is validated using a
local single-node Kafka cluster and at-least-once delivery.


### Spark Structured Streaming Validation

| Metric | Validated result |
|---|---:|
| Unique streaming events | 22,689 |
| Live incremental events | 5,042 |
| Gold station-window records | 10,084 |
| Record reconciliation difference | 0 |
| Interrupted micro-batch recovery | Passed |
| Project regression tests passed | 124 |

See [Spark Structured Streaming](spark_structured_streaming.md)
for architecture, execution, validation and known operational limitations.


### PostgreSQL Analytical Serving Validation

| Metric | Validated result |
|---|---:|
| Historical analytical records | 1,375,859 |
| Streaming availability records | 10,084 |
| Total PostgreSQL business records | 1,385,943 |
| Historical trips represented | 8,818,083 |
| Analytical SQL views | 9 |
| Top route query execution time reduction | 99.93% |
| Inbound route query execution time reduction | 98.77% |
| Query result reconciliation | Passed |
| Project regression tests passed | 139 |

Query performance improvements are measured local
benchmark results.

See [PostgreSQL Analytical Serving Layer](postgres_serving.md)
for architecture, validation, benchmarks and operational limitations.

### Apache Airflow Orchestration Validation

| Metric | Validated result |
|---|---:|
| Orchestration DAGs | 4 |
| Defined tasks | 19 |
| Historical pipeline tasks passed | 7 |
| Streaming pipeline tasks passed | 8 |
| New live streaming events | 5,042 |
| Total unique streaming events | 27,731 |
| Gold station-window records | 12,605 |
| Kafka offset lag | 0 |
| Existing Gold files preserved | 457 |
| Gold reconciliation differences | 0 |
| Retry and controlled recovery validation | Passed |
| Project regression tests passed | 148 |
| Airflow DAG structure tests passed | 6 |
| Combined automated tests passed | 154 |

See [Airflow Orchestration](airflow_orchestration.md)
for architecture, installation, execution, recovery
validation and operational limitations.

### Data Quality and Monitoring Validation

| Metric | Validated result |
|---|---:|
| Quality scopes | 6 |
| Configured quality rules | 38 |
| Airflow DAGs | 6 |
| Defined Airflow tasks | 26 |
| Historical trips | 8,818,083 |
| Unique streaming events | 32,773 |
| Station-window records | 15,126 |
| PostgreSQL streaming row mismatches | 0 |
| Existing Gold files preserved | 597 |
| Kafka offset lag | 0 |
| Quality failure propagation | Passed |
| Quality-specific unit tests | 32 |
| Project regression tests | 180 |
| Airflow structural tests | 8 |
| Combined automated tests passed | 188 |

See [Data Quality and Monitoring](data_quality_monitoring.md)
for quality rules, monitoring, alerts, execution commands,
validation results and operational limitations.

### GitHub Actions CI/CD Validation

| Metric | Validated result |
|---|---:|
| Workflow jobs | 4 |
| Project regression tests passed | 180 |
| Airflow structural tests passed | 8 |
| Combined automated tests passed | 188 |
| PostgreSQL service isolation | Passed |
| Airflow dependency integrity | Passed |
| Continuous delivery | Passed |
| SHA-256 artifact verification | Passed |
| Commit provenance verification | Passed |
| Controlled CI failure propagation | Passed |
| Failed-run delivery artifacts | 0 |

See [GitHub Actions CI/CD](github_actions_ci_cd.md)
for workflow architecture, security controls,
continuous delivery and validation evidence.
