# Urban Mobility Intelligence Platform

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
- Milestone 4: Azure storage integration — Upcoming

### Validated Project Metrics

| Metric | Result |
|---|---:|
| Historical trip records | 8,818,083 |
| Source months | 2 |
| Historical CSV files | 8 |
| GBFS stations in profiled snapshot | 2,521 |
| Automated ingestion tests passed | 10 |

The current ingestion implementation has been validated
using local filesystem storage.

### Technical Documentation

- [Platform Architecture](docs/architecture.md)
- [Data Contracts](docs/data_contracts.md)
- [Historical Batch Ingestion](docs/batch_ingestion.md)
