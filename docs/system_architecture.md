# Implemented System Architecture

## Architecture Overview

The Urban Mobility Intelligence Platform combines historical
batch processing and incremental real-time mobility ingestion.

The implementation uses a layered data architecture, dimensional
modeling, analytical serving, dependency-aware orchestration,
configuration-driven quality validation and protected CI/CD.

The platform was validated in a resource-constrained local WSL
environment, with regression testing and continuous delivery
executed on GitHub-hosted runners.

## Historical Batch Architecture

```mermaid
flowchart TD
    A["Citi Bike monthly ZIP archives"] --> B["Python batch ingestion"]
    B --> C["Raw ZIP storage"]
    C --> D["Bronze CSV extraction and manifests"]

    C --> E["Azure Blob publication via Azurite"]
    D --> E

    D --> F["Apache Spark batch processing"]
    F --> G["Silver cleaned and deduplicated trips"]
    G --> H["Gold dimensional modeling"]
    H --> I["Dimensions and fact trips"]
    I --> J["Analytical marts"]

    J --> K{"Historical quality gate"}
    K -->|Passed| L["PostgreSQL analytical publication"]
    K -->|Failed| M["Block serving and preserve evidence"]

    L --> N["PostgreSQL historical reconciliation"]
    N --> O["SQL analytical consumption"]
```

Historical processing preserves source-month lineage and
publication manifests. Azure Blob integration is validated
through the local Azurite storage emulator.

The Spark processing runtime reads the local data lake.
PostgreSQL serves analytical marts and dimensions rather than
a duplicate of the complete historical fact dataset.

The historical quality gate executes before serving publication,
with additional PostgreSQL reconciliation afterward.

## Incremental Streaming Architecture

```mermaid
flowchart TD
    A["Live Citi Bike GBFS feeds"] --> B["GBFS polling and snapshot storage"]
    B --> C["Deterministic event identification"]
    C --> D["Kafka publication and recovery"]

    D --> E["Station status topic"]
    D --> F["Station information topic"]
    D --> G["Dead-letter topic"]

    E --> H["Spark Structured Streaming"]
    F --> H
    G --> H

    H --> I["Append-only Bronze event Parquet"]
    I --> J["Silver event classification"]
    J --> K["Stateful event deduplication"]
    K --> L["Deduplicated Silver events"]

    L --> M["Station availability aggregation"]
    M --> N["Versioned Gold availability revisions"]
    N --> O{"Streaming quality gate"}

    O -->|Passed| P["PostgreSQL revision-aware upserts"]
    O -->|Failed| Q["Block serving and preserve evidence"]

    P --> R["PostgreSQL streaming reconciliation"]
    R --> S["Station-window analytics"]

    T["Persistent Spark checkpoints"] -.-> H
    T -.-> J
    T -.-> K
    T -.-> M
```

The streaming architecture uses bounded incremental executions,
persistent checkpoints, deterministic event identifiers and
stateful deduplication.

Availability aggregates are versioned so existing published
data can be preserved while newer revisions are incorporated
into the analytical serving layer.

Kafka offset continuity is checked before polling and after
Bronze consumption. The local Kafka retention configuration
limits the available historical replay horizon.

## Orchestration and Quality Control

```mermaid
flowchart TD
    A["Apache Airflow"] --> B["Historical pipeline DAG"]
    A --> C["Streaming pipeline DAG"]
    A --> D["Independent monitoring DAG"]
    A --> E["Controlled validation DAGs"]

    B --> F["Historical processing and serving"]
    C --> G["Incremental streaming and serving"]
    D --> H["Freshness and pipeline health"]

    F --> I["Configuration-driven quality engine"]
    G --> I
    H --> I

    I --> J["Persistent JSON quality reports"]
    I --> K["Severity-aware quality decisions"]
    K --> L["Warning alerts"]
    K --> M["Critical failure blocks downstream work"]
```

The platform contains six Airflow DAGs with 26 defined tasks.

Historical and streaming pipelines are manually triggered in
the validated local deployment, with sequential execution
configured to accommodate available system memory.

A controlled recovery DAG demonstrates retry handling, while
a controlled quality validation DAG demonstrates severity-aware
downstream execution behavior.

## Continuous Integration and Delivery

```mermaid
flowchart TD
    A["Feature branch commit"] --> B["GitHub Actions"]
    B --> C["Core regression - 180 tests"]
    B --> D["Airflow regression - 8 tests"]

    C --> E{"Aggregate CI validation"}
    D --> E

    E -->|Failed| F["Delivery blocked"]
    E -->|Passed| G{"Workflow event"}

    G -->|Pull request| H["Protected main merge eligibility"]
    G -->|Eligible push or manual run| I["Versioned source archive"]

    H --> J["Merge to main"]
    J --> B

    I --> K["Commit provenance manifest"]
    K --> L["SHA-256 checksums"]
    L --> M["Validated delivery artifact"]
```

Main branch rules require pull requests and successful
CI validation from GitHub Actions.

Force pushes and branch deletion are blocked. The configured
ruleset has no bypass actors.

Continuous delivery creates a verified source package from
the validated Git commit. It does not deploy a production
infrastructure environment.

## Deployment Boundary

The validated deployment uses:

- WSL2 and local Python environments.
- Local Spark execution.
- Docker-hosted Azurite, Kafka and PostgreSQL.
- Dedicated Airflow environment with SQLite metadata.
- Persistent local data lake and checkpoint storage.
- GitHub-hosted CI and continuous delivery.

Production cloud deployment, high availability, distributed
Spark execution and enterprise workload scaling remain
future enhancements.
