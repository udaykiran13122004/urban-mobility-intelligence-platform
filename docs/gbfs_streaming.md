# Real-Time GBFS Ingestion Pipeline

## Objective

Acquire live Citi Bike GBFS data, preserve source snapshots,
validate station records, and publish versioned mobility
events to Apache Kafka.

The implementation uses Python, GBFS 2.3, Apache Kafka
and local filesystem storage.

## Architecture

Live GBFS API
-> HTTP client
-> Compressed raw snapshot archive
-> Event validation and normalization
-> Deterministic event identity
-> Kafka publication
-> Publication receipts
-> Independent consumer verification

## Implemented Components

| Module | Responsibility |
|---|---|
| gbfs_client.py | API discovery, HTTP retries and response validation |
| gbfs_events.py | Station event normalization and data quality rules |
| event_identity.py | Deterministic identities and duplicate resolution |
| snapshot_store.py | Immutable compressed snapshot persistence |
| publish_gbfs.py | Kafka event publication and delivery receipts |
| verify_gbfs.py | Independent Kafka consumer reconciliation |
| run_gbfs.py | Automated polling, recovery and execution auditing |

## Kafka Topics

- mobility.gbfs.station-information.v1
- mobility.gbfs.station-status.v1
- mobility.gbfs.dead-letter.v1

Station identifiers are used as message keys for valid
station events.

Dead-letter events use deterministic event identifiers
as message keys.

## Event Contract

Events include:

- Schema version.
- Source system and event type.
- Station identifier.
- Source update timestamp.
- Ingestion timestamp.
- Snapshot SHA-256 checksum.
- Source record index.
- Normalized station attributes.
- Data quality flags.
- Deterministic event identity.

Station identifiers and historical short codes are
preserved as strings.

## Data Quality

The pipeline validates required fields, coordinates,
availability counts, station operating flags and vehicle
type inventories.

Stale or suspicious station-report timestamps generate
quality warnings rather than automatically rejecting
otherwise valid records.

Identical normalized station records within a snapshot
are suppressed. Conflicting valid records for the same
station are routed to dead-letter handling.

Complete original source payloads remain recoverable
from the raw snapshot archive.

## Snapshot Persistence

Snapshots are stored under:

    raw/gbfs_live/
        feed=<feed_name>/
            source_date=<YYYY-MM-DD>/
                snapshot=<timestamp>-<sha256>/
                    payload.json.gz
                    _manifest.json

The implementation uses gzip compression, checksum
verification, disk-space protection and staged publication.

Existing historical GBFS snapshots are not modified.

## Polling Configuration

Minimum polling intervals:

- Station status: 60 seconds.
- Station information: 300 seconds.
- Discovery: 300 seconds.

Higher advertised source TTL values extend the relevant
polling interval.

Execution is bounded and defaults to three cycles.

## Delivery and Recovery

Kafka delivery callbacks are reconciled against expected
message counts.

Completed snapshot publications generate receipts
containing event inventory checksums and partition offsets.

Previously completed publications are skipped.

On startup, archived station snapshots without completed
publication receipts are recovered.

The delivery model is at-least-once. A failure before receipt
publication may result in duplicate Kafka events.

Deterministic identities support downstream deduplication.

## Validated Implementation Results

| Metric | Result |
|---|---:|
| Stations per validated source snapshot | 2,521 |
| Station information events verified | 5,042 |
| Station status events verified | 12,605 |
| Total GBFS events independently verified | 17,647 |
| Successful publication receipts | 7 |
| Automated polling cycles | 3 |
| Events published through automated polling | 10,084 |
| Events recovered after simulated failure | 2,521 |
| Source-to-Kafka reconciliation difference | 0 |
| Initial snapshot compression reduction | 89.52% |
| GBFS automated tests passed | 27 |
| Total project regression tests passed | 111 |

These metrics describe the validated development runs.
Live source counts and compression ratios may change.

## Execution Instructions

Configure the local data root:

    export MOBILITY_DATA_ROOT="/path/to/local/data"

Start Kafka:

    docker compose -f infra/kafka/compose.yml start kafka

Validate Kafka configuration:

    python -m src.streaming.validate_topics

Execute bounded polling:

    python -m src.streaming.run_gbfs --cycles 3

Recover pending publications:

    python -m src.streaming.run_gbfs --recover-only

Verify the latest publication receipts:

    python -m src.streaming.verify_gbfs

Execute GBFS automated tests:

    python -m unittest discover -s tests -p "test_gbfs_streaming.py" -v

Execute all project tests:

    python -m unittest discover -s tests -v

## Audit Locations

Audit artifacts are generated outside the Git repository.

    audit/gbfs/publications/
    audit/gbfs/polling/
    audit/gbfs/verification/

## Current Limitations

The implementation uses local filesystem storage and a
single-node development Kafka cluster.

Snapshot storage and Kafka publication are not part of
a distributed atomic transaction.

The polling process supports bounded execution and
single-process coordination.

Polling schedules are not persisted across restarts.

Kafka receipts record historical delivery acknowledgments
and do not guarantee indefinite message retention.

Automatic raw snapshot retention and distributed production
orchestration remain future enhancements.

The controlled recovery tests simulate publication failure,
rather than proving recovery from every broker or host failure.

Spark Structured Streaming consumption, checkpointing and
downstream event deduplication will be implemented in
the next milestone.
