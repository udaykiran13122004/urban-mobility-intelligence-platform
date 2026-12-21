# PostgreSQL Analytical Serving Layer

## Objective

Provide a relational analytical serving layer for
historical mobility analytics and streaming station
availability using PostgreSQL.

## Architecture

Historical Gold Parquet -> Spark -> PostgreSQL analytics

Streaming Gold revisions -> Latest station-window
selection -> PostgreSQL staging -> Transactional upsert

PostgreSQL is deployed locally through Docker Compose.

## Runtime

- PostgreSQL 17.12
- Python Psycopg 3.3.4
- Apache Spark / PySpark 4.1.4
- Host endpoint: 127.0.0.1:15432
- Database: urban_mobility
- Container memory limit: 768 MiB
- Persistent Docker volume
- UTC database timezone

## Database Schemas

- analytics: versioned dimensions and historical marts
- streaming: latest station-window availability records
- ops: execution audit records
- control: checksum-validated schema migrations

## Access Control

Three database roles separate administrative operations,
data loading and analytical consumption.

The loader supports temporary staging and authorized
data modifications without permanent schema creation.

The reader has analytical SELECT access and cannot
modify analytical records or access operational audits.

Database passwords are stored in ignored local secret
files and are not committed to Git.

TCP password authentication and incorrect password
rejection were independently validated.

## Historical Publication

Gold publication inventories are validated using SHA-256
checksums, manifest lineage and record reconciliation.

Dimension snapshots retain their original versions.

Data is transferred using PostgreSQL COPY and Spark
partition-wise iteration without collecting entire
datasets into driver memory.

Each monthly publication and its completion audit use
one database transaction.

Existing publications are validated through staged
record comparison and skipped when identical.

Conflicting publications are rejected.

A real schema constraint failure was observed during
initial route loading. Transaction rollback preserved
all analytical tables, and a corrective migration
resolved the schema mismatch.

## Streaming Publication

Published revisions are validated against checkpoint
identity, revision manifests and expected row counts.

The latest revision is selected for each station and
five-minute UTC window.

New keys are inserted. Newer revisions update existing
keys. Identical revisions are skipped.

Older revisions, conflicting records, unrelated query
identities and incomplete snapshots are rejected.

The streaming source checksum is generated at serving
time. Original publication-time file checksums are not
available in streaming revision manifests.

The update and rejection paths were validated using
isolated PostgreSQL temporary-table integration tests.

## Analytical Views

Nine analytical views expose historical demand,
station and route performance, monthly summaries,
and streaming availability.

Historical joins include dimension version keys to
prevent join multiplication.

Streaming station enrichment uses the latest published
historical dimension version. Unmatched stations remain
visible.

Monthly duration averages use weighted calculations
based on valid duration observations.

## Validated Results

| Metric | Result |
|---|---:|
| Published historical months | 2 |
| Historical trips represented | 8,818,083 |
| Versioned dimension records | 5,022 |
| Historical analytical mart records | 1,370,837 |
| Route performance records | 1,364,412 |
| Historical business records | 1,375,859 |
| Streaming station-window records | 10,084 |
| Total PostgreSQL business records | 1,385,943 |
| Streaming status observations | 15,126 |
| Analytical views | 9 |
| Automated regression tests passed | 139 |
| Regression execution time | 62.515 seconds |

## Query Performance

Targeted indexes were evaluated using local query
execution benchmarks.

| Query | Before | After | Reduction | Speedup |
|---|---:|---:|---:|---:|
| Top routes | 551.233 ms | 0.378 ms | 99.93% | 1458.29x |
| Inbound routes | 17.838 ms | 0.220 ms | 98.77% | 81.08x |

Result checksums and record counts remained unchanged.

These are measured median execution times on the
local development environment. Performance depends
on workload, cache state, data distribution and
hardware resources.

The database measured 735 MB before the additional
analytical performance indexes were created.

## Execution

The following commands assume the project environment,
local database secrets, Gold publications and streaming
checkpoints are already available.

Start PostgreSQL:

    docker compose -f infra/postgres/compose.yml up -d

Initialize roles and permissions:

    python -m src.serving.bootstrap_database

Apply migrations:

    python -m src.serving.migrate

Load historical publications:

    python -m src.serving.run_historical --month 202610
    python -m src.serving.run_historical --month 202611

Verify historical publication integrity:

    python -m src.serving.verify_historical --month 202610
    python -m src.serving.verify_historical --month 202611

Load streaming availability:

    python -m src.serving.run_availability

Run regression tests with PostgreSQL integration:

    MOBILITY_POSTGRES_INTEGRATION=1 python -m unittest discover -s tests -v

Stop PostgreSQL without deleting its volume:

    docker compose -f infra/postgres/compose.yml stop postgres

## Operational Limitations

- Local single-node PostgreSQL deployment.
- No distributed database availability or failover.
- Production TLS, backup and disaster recovery are
  outside the current implementation scope.
- Individual historical trip facts remain in Gold Parquet.
- Streaming availability represents the latest published
  observations, not guaranteed current live conditions.
- Source publications are expected to remain immutable
  during serving execution.
- Abrupt process termination can leave a RUNNING audit.
- Spark socket resource warnings remain unresolved.
- Query benchmarks are local measurements and are not
  general production performance guarantees.

All 139 automated regression tests passed.
