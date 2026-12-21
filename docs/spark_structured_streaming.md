# Spark Structured Streaming

## Objective

Process live Citi Bike GBFS events through Kafka and a
checkpoint-backed Bronze, Silver and Gold streaming architecture.

## Architecture

GBFS API -> Kafka -> Streaming Bronze -> Classified Silver
-> Deduplicated Silver -> Gold Station Availability

## Runtime

- Apache Spark / PySpark 4.1.4
- Scala 2.13
- Java 17
- Kafka connector: spark-sql-kafka-0-10_2.13:4.1.4
- Local execution: local[2]
- Driver memory: 1 GB
- Kafka broker: Apache Kafka 4.2.2
- UTC event-time processing
- AvailableNow bounded streaming execution

## Bronze

Bronze preserves original Kafka key and value bytes,
topic, partition, offset and Kafka timestamp metadata.

Checkpoint-backed ingestion resumes previously processed
offsets and uses partitioned Parquet output.

## Silver

The classified layer applies explicit JSON schemas,
event envelope validation and business quality rules.

Accepted, accepted-with-warning and rejected records
are preserved for auditability.

The deduplicated layer retains accepted events and uses
event IDs with a two-hour event-time watermark.

Deduplication guarantees are bounded by watermark policy.

## Gold

The station availability mart aggregates status events
into five-minute UTC windows.

Fresh observations require a station report no more
than 300 seconds older than the event timestamp.

Shortage metrics use eligible operational observations.

Gold uses update-mode aggregation and versioned
micro-batch Parquet publication through foreachBatch.

The revision sink binds output to checkpoint query
identity and aggregation policy. Existing revisions
are validated on replay rather than overwritten.

Consumers select the latest revision for each
station and window.

## Validated Results

| Metric | Result |
|---|---:|
| Initial streaming events | 17,647 |
| Incremental events | 5,042 |
| Total unique streaming events | 22,689 |
| Station information events | 7,563 |
| Station status events | 15,126 |
| Clean accepted events | 22,419 |
| Accepted with warnings | 270 |
| Rejected events | 0 |
| Gold station-window records | 10,084 |
| Fresh status observations | 14,670 |
| Bike shortage observations | 1,088 |
| Dock shortage observations | 750 |
| Gold batch revisions | 14 |
| Previously published files preserved | 317 |
| Gold reconciliation difference | 0 |
| Project regression tests passed | 124 |

## Execution

Run the following modules sequentially:

1. src.streaming.run_gbfs --cycles 1
2. src.streaming.run_bronze
3. src.streaming.run_silver_classified
4. src.streaming.run_silver_events
5. src.streaming.run_availability

Existing checkpoints must be retained during replay.

## Recovery Validation

An isolated foreachBatch test injects a failure after
publication but before Spark commits its micro-batch.

Restarting with the same checkpoint verifies the existing
revision, skips duplicate publication and completes the
checkpoint commit.

This validates callback failure recovery, not every
possible machine or distributed storage failure.

## Known Operational Limitations

- Local single-node execution, not a distributed cluster.
- Local Parquet publication is not a distributed transaction.
- Kafka retention limits historical replay availability.
- Late-event handling is bounded by the configured watermark.
- Intermittent BlockManager heartbeat errors were observed
  during Kafka-connected Spark execution.
- Socket resource warnings and missing checkpoint checksum
  warnings were observed during regression testing.
- All 124 tests passed despite the observed warnings.
- A subsequent isolated runtime diagnostic passed, but the
  root cause of the intermittent errors remains unresolved.

Operational hardening remains future work.
