# Historical Batch Ingestion

## Overview

The historical batch ingestion pipeline acquires Citi Bike
monthly trip archives, validates source integrity and
publishes partitioned Bronze datasets.

The implementation uses the Python standard library and
supports sequential local execution.

## Implemented Components

| Component | Responsibility |
|---|---|
| config/sources.toml | Source and storage configuration |
| src/settings.py | Configuration and environment management |
| src/ingestion/download_trips.py | Archive download and validation |
| src/ingestion/extract_trips.py | CSV validation and Bronze ingestion |
| src/ingestion/run_batch.py | Unified execution and auditing |
| tests/test_batch_ingestion.py | Automated ingestion tests |

## Validated Historical Datasets

| Source month | CSV files | Records |
|---|---:|---:|
| October 2026 | 4 | 5,088,365 |
| November 2026 | 4 | 3,729,718 |
| Total | 8 | 8,818,083 |

## Bronze Partitioning

Historical trip records are partitioned by source month.

    bronze/trips/
        source_month=202610/
        source_month=202611/

Each partition contains the extracted source CSV files
and a JSON ingestion manifest.

## Reliability Features

- Configurable historical source URLs.
- Download retry and timeout handling.
- Temporary file staging.
- ZIP integrity validation.
- CSV schema and column-count validation.
- SHA-256 checksum verification.
- Partition-level ingestion manifests.
- Idempotent download and extraction.
- Execution-stage auditing.
- Failure propagation and interruption handling.

## Execution Auditing

Every batch execution generates an independent JSON
audit record containing:

- Unique run ID.
- Source month.
- UTC execution timestamps.
- Pipeline and stage-level statuses.
- Execution durations.
- Bronze record counts.
- Manifest location.
- Failure details when applicable.

## Execution Instructions

Configure an appropriate local data directory:

    export MOBILITY_DATA_ROOT="/path/to/local/data"

Execute the baseline ingestion:

    python3 -m src.ingestion.run_batch --month 202610

Execute the subsequent monthly ingestion:

    python3 -m src.ingestion.run_batch --month 202611

## Validation Results

- Historical records ingested: 8,818,083.
- Bronze partitions: 2.
- Source CSV files: 8.
- Repeated download validation: PASSED.
- Repeated extraction validation: PASSED.
- Manifest reconciliation: PASSED.
- Successful execution auditing: PASSED.
- Interruption capture and retry: PASSED.
- Controlled invalid-input failure: PASSED.
- Automated tests: 10 passed, 0 failed.

Automated tests can be executed using:

    python3 -m unittest discover -s tests -v

Tests use isolated synthetic fixtures and do not require
access to the live historical data source.

## Current Limitations

The current pipeline uses local filesystem storage.
Azure Data Lake Storage integration is not yet implemented.

Concurrent ingestion coordination, exhaustive network
failure testing and production scheduling remain outside
the current implementation.

Business-level data cleansing, ride deduplication and
analytical transformations will be implemented in the
Spark processing milestones.

Source data and generated execution artifacts are
maintained outside the Git repository.
