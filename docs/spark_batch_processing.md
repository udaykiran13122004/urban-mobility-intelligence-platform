# Apache Spark Batch Processing

## Overview

The historical processing pipeline transforms validated
Bronze CSV datasets into partitioned Silver Parquet datasets
using Apache Spark in local execution mode.

The implementation supports source integrity validation,
data profiling, timezone-aware transformations, quality
classification, deterministic deduplication, incremental
publication and independent reconciliation.

## Execution Environment

| Component | Configuration |
|---|---|
| Operating environment | Ubuntu on WSL 2 |
| Physical laptop memory | 8 GB |
| Python | 3.14.4 |
| Java | OpenJDK 17 |
| Apache Spark | 4.1.4 |
| Execution mode | local[2] |
| Driver JVM heap | 1 GB |
| Default shuffle partitions | 16 |
| Duplicate analysis shuffle partitions | 64 |
| Adaptive Query Execution | Enabled |
| Silver file format | Snappy-compressed Parquet |

Temporary Spark processing files are stored on the
configured local data drive. Intermediate classified
datasets are materialized to disk rather than cached
entirely in memory.

## Implemented Components

| Module | Responsibility |
|---|---|
| spark_session.py | Configuration-driven Spark initialization |
| schemas.py | Explicit Bronze schemas |
| read_bronze.py | Manifest-driven source loading |
| profile_trips.py | Historical data quality profiling |
| profile_duplicates.py | Exact global ride ID analysis |
| timestamp_utils.py | Timestamp parsing and DST handling |
| clean_trips.py | Business transformations and quality classification |
| deduplicate_trips.py | Exact and conflicting duplicate resolution |
| run_silver.py | Staged Silver publication and auditing |
| reconcile_silver.py | Independent persisted data reconciliation |

## Validated Dataset Metrics

| Metric | October 2026 | November 2026 | Total |
|---|---:|---:|---:|
| Source records | 5,088,365 | 3,729,718 | 8,818,083 |
| Accepted records | 5,088,365 | 3,729,718 | 8,818,083 |
| Clean records | 5,071,552 | 3,705,679 | 8,777,231 |
| Accepted with warnings | 16,813 | 24,039 | 40,852 |
| Ambiguous-duration records | 36 | 10,313 | 10,349 |
| Rejected records | 0 | 0 | 0 |
| Record count discrepancy | 0 | 0 | 0 |

All 8,818,083 persisted Silver ride IDs were independently
verified as globally unique.

Ambiguous-duration records are included in accepted
records with warnings.

## Daylight Saving Time Investigation

Historical trip timestamps do not contain explicit
timezone offsets. The processing implementation assumes
that these values represent America/New_York local time,
consistent with the observed November DST anomaly.

November profiling identified 1,137 negative wall-clock
durations. All occurred within the repeated DST hour on
November 1, 2026.

A total of 10,349 records across the two source months
contained ambiguous local timestamps, including 36
October trips ending during the November transition.

The pipeline preserves local timestamps, flags ambiguous
timestamps and avoids assigning an unsupported exact
elapsed duration.

Controlled tests validate normal timestamp conversion,
fractional-second precision, ambiguous local times,
nonexistent local times and elapsed durations across
DST transitions.

## Data Quality Strategy

Records are classified as:

- ACCEPTED
- ACCEPTED_WITH_WARNINGS
- REJECTED

Missing station information and recoverable coordinate
issues are retained with explicit quality warnings.

Critical identifier, category and timestamp problems
are rejected.

Exact duplicate ride IDs retain one deterministic copy.
Conflicting eligible duplicate records are quarantined.

Rejected records retain their original source values
for investigation.

## Silver Publication

Silver outputs are partitioned by source month:

    silver/trips/
        source_month=202610/
            accepted/
            rejected/
            _manifest.json

        source_month=202611/
            accepted/
            rejected/
            _manifest.json

Publication uses temporary staging, source checksums,
output record reconciliation and SHA-256 file inventories.

Existing monthly partitions are validated and reused
without unnecessary rewriting.

Cross-month ride ID collisions block incoming publication.

Execution audits are written to the local audit directory.

## Storage Optimization

| Dataset | Bronze CSV | Silver Parquet |
|---|---:|---:|
| October | 961 MiB | 455 MiB |
| November | 704 MiB | 333 MiB |
| Total | 1,665 MiB | 788 MiB |

Approximate storage reduction: 52.67 percent, based
on rounded local disk usage measurements.

## Execution Instructions

Activate the project virtual environment:

    source .venv/bin/activate

Install dependencies:

    python -m pip install -r requirements.txt

Ensure that a compatible Java runtime is installed.

Configure the local data directory:

    export MOBILITY_DATA_ROOT="/path/to/local/data"

Profile historical data:

    python -m src.processing.profile_trips --month 202610
    python -m src.processing.profile_trips --month 202611

Analyze duplicate ride IDs:

    python -m src.processing.profile_duplicates

Publish the Silver datasets:

    python -m src.processing.run_silver --month 202610
    python -m src.processing.run_silver --month 202611

Independently reconcile the published outputs:

    python -m src.processing.reconcile_silver

Execute automated tests:

    python -m unittest discover -s tests -v

## Validated Execution Results

- October baseline publication: PASSED.
- November incremental publication: PASSED.
- October idempotent replay: PASSED.
- November idempotent replay: PASSED.
- Unchanged publication manifests: PASSED.
- Independent persisted record reconciliation: PASSED.
- Cross-month uniqueness: PASSED.
- Spark automated tests: 16 passed.
- Complete regression suite: 42 passed, 0 failed.

Tests use isolated synthetic datasets. Disk-space
conditions are simulated in selected tests, while
the actual pipeline retains its disk-space safeguard.

## Implementation Boundaries

Silver publication currently uses local filesystem storage.
Uploading Silver outputs to Azurite has not been implemented.

The existing Azurite integration covers historical raw
archives and Bronze datasets, not an actual Azure cloud
or ADLS Gen2 deployment.

Publication assumes sequential execution and immutable
monthly source files. It does not provide distributed
transactional or concurrent-writer guarantees.

Changes to transformation semantics require explicit
pipeline version management and a controlled rebuild.

Non-fatal socket resource warnings were observed during
automated Spark testing.

Distributed cluster deployment, Gold analytical modeling
and production scheduling remain subsequent work.
