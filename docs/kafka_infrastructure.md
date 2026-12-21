# Kafka Streaming Infrastructure

## Overview

The Urban Mobility Intelligence Platform uses Apache Kafka
as a persistent event-streaming layer for real-time GBFS
station information and station status ingestion.

The implementation runs locally using Docker Compose
without requiring paid cloud services.

## Infrastructure

- Apache Kafka: 4.2.2
- Deployment mode: KRaft
- Brokers: 1
- Controller: Combined broker/controller
- Python Kafka client: confluent-kafka 2.16.2
- Host bootstrap server: 127.0.0.1:9092
- Internal bootstrap server: kafka:19092
- Persistent volume: mobility-kafka-data
- Container memory limit: 1280 MiB
- Kafka maximum JVM heap: 512 MiB
- Container CPU limit: 1 CPU

## Topic Design

| Topic | Partitions | Replication Factor | Retention |
|---|---:|---:|---:|
| mobility.gbfs.station-status.v1 | 3 | 1 | 24 hours |
| mobility.gbfs.station-information.v1 | 1 | 1 | 24 hours |
| mobility.gbfs.dead-letter.v1 | 1 | 1 | 24 hours |
| mobility.smoke-test.v1 | 1 | 1 | 24 hours |

All configured topics use the delete cleanup policy.

Size-based retention is configured per partition.

Retention thresholds are not strict disk usage limits.

Automatic topic creation is disabled.

The smoke-test topic isolates synthetic validation records
from actual GBFS streaming events.

## Implementation Components

| Component | Responsibility |
|---|---|
| infra/kafka/compose.yml | Kafka deployment and resource management |
| config/sources.toml | Kafka connection and topic configuration |
| src/streaming/create_topics.py | Idempotent topic initialization |
| src/streaming/kafka_client.py | Reusable Python Kafka clients |
| src/streaming/validate_topics.py | Topic reconciliation and drift detection |
| tests/test_kafka_infrastructure.py | Automated infrastructure tests |

## Producer Reliability

The Python producer supports:

- Configuration-driven topic resolution.
- Keyed JSON event publication.
- Idempotent producer retries.
- Acknowledgment from all in-sync replicas.
- LZ4 compression.
- Bounded producer queues.
- Batch and individual event size limits.
- Delivery callback reconciliation.
- Detection of incomplete or unsuccessful deliveries.

Producer idempotence does not guarantee end-to-end
exactly-once processing.

## Consumer Reliability

Consumers use explicit offset management with automatic
offset commits and automatic offset storage disabled.

The restart recovery test demonstrates that a committed
offset can be retrieved after a graceful broker restart.

Consumers can replay retained historical events.

## Validation Results

The infrastructure has been validated through:

- KRaft metadata quorum inspection.
- Host and internal broker connectivity.
- Creation of four topics and six partitions.
- Idempotent topic initialization.
- CLI publication and consumption of two keyed events.
- Python publication and consumption of five keyed events.
- Preservation of three additional recovery-test events.
- Consumer offset persistence after broker restart.
- Resumption from the previously committed offset.
- Historical message replay.
- Configuration drift detection.
- Controlled delivery failure tests.
- Queue backpressure recovery tests.

The restart validation generated a JSON audit record
under the external data directory:

    audit/kafka/

Automated Kafka tests: 23 passed, 0 failed.

Complete project regression suite: 84 passed, 0 failed.

## Execution Instructions

Start the broker:

    docker compose -f infra/kafka/compose.yml up -d

Wait until the broker is ready.

Initialize and reconcile topics:

    python -m src.streaming.create_topics

Validate topic configuration independently:

    python -m src.streaming.validate_topics

Run isolated Kafka unit tests:

    python -m unittest discover -s tests \
        -p 'test_kafka_infrastructure.py' -v

Stop Kafka while preserving its stored data:

    docker compose -f infra/kafka/compose.yml stop kafka

Restart an existing container:

    docker compose -f infra/kafka/compose.yml start kafka

Avoid removing the persistent volume unless a complete
Kafka data reset is intentionally required.

## Current Limitations

The current topology is intended for resource-constrained
local development.

A single broker with replication factor one does not
provide high availability or multi-broker fault tolerance.

PLAINTEXT communication is restricted to local development
and is not a production security configuration.

Graceful restart recovery has been validated, but sudden
power-loss recovery and disaster recovery have not.

Live GBFS event production and Spark Structured Streaming
consumption are implemented in subsequent milestones.
