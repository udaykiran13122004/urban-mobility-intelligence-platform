# Urban Mobility Intelligence Platform Architecture

## Objective

Integrate historical bicycle trips and live station
availability for urban mobility analytics.

## Proposed Architecture

```mermaid
flowchart TD
    A[Historical Citi Bike CSV] --> B[Python Batch Ingestion]
    C[GBFS JSON API] --> D[Python Polling Producer]
    E[Apache Airflow] -. Orchestrates .-> B

    D --> F[Apache Kafka]

    B --> G[Batch Bronze Data]
    F --> H[Spark Structured Streaming]
    H --> I[Streaming Bronze Data]

    G --> J[Spark Batch Transformations]
    I --> K[Streaming Transformations]

    J --> L[Silver Layer]
    K --> L

    L --> M[Gold Analytical Models]
    M --> N[PostgreSQL Serving Layer]
    N --> O[Urban Mobility Analytics]

    J --> P[Data Quality and Audit]
    K --> P
```

## Storage Strategy

Local development:
- Source code in the Ubuntu WSL filesystem.
- Raw datasets on the Windows D drive.
- Docker-based services tested incrementally.

Planned cloud deployment:
- Microsoft Azure.
- Azure Data Lake Storage Gen2.
- Bronze, Silver and Gold data layers.

Azure deployment has not yet been implemented.

## Batch Pipeline

- Acquire monthly historical archives.
- Validate archive contents and source schemas.
- Ingest raw trip records.
- Clean and standardize historical observations.
- Support incremental monthly ingestion.
- Produce analytical aggregates.

## Streaming Pipeline

- Discover GBFS endpoints.
- Poll station status respecting source cache TTL.
- Publish station snapshot events to Kafka.
- Process events with Spark Structured Streaming.
- Capture event time and ingestion time.
- Implement checkpointing and duplicate handling.
- Produce station availability metrics.

GBFS polling provides near-real-time snapshots,
not individual bicycle rental transaction events.

## Analytical Models

Planned models:

- Station dimension.
- Date and time dimensions.
- Historical trip fact.
- Station availability snapshot fact.
- Daily mobility demand mart.
- Station availability and shortage mart.

## Reliability

- Schema validation.
- Referential integrity checks.
- Incremental processing and replay.
- Pipeline audit logs.
- Failure handling.
- Data freshness monitoring.
- Automated tests and planned GitHub Actions CI.

## Development Constraints

The development laptop has 8 GB physical RAM.
Services will be developed and tested incrementally
to control CPU, memory and disk consumption.

The architecture represents the planned system.
Only source acquisition and initial profiling
have been validated at this stage.
