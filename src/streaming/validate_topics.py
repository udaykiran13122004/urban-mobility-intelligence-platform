import json

from confluent_kafka.admin import (
    ConfigResource,
    ResourceType
)

from src.settings import load_config
from src.streaming.kafka_client import get_admin_client


class KafkaConfigurationError(RuntimeError):
    """Raised when Kafka infrastructure differs from configuration."""


def validate_topics(config=None, admin=None):
    """Verify configured topic metadata and retention policies."""

    if config is None:
        config = load_config()["kafka"]

    if admin is None:
        admin = get_admin_client("mobility-topic-validator")

    metadata = admin.list_topics(timeout=15)

    resources = [
        ConfigResource(ResourceType.TOPIC, topic["name"])
        for topic in config["topics"].values()
    ]

    futures = admin.describe_configs(
        resources,
        request_timeout=15
    )

    results = {}

    for resource, topic in zip(
        resources,
        config["topics"].values()
    ):

        name = topic["name"]

        actual = metadata.topics.get(name)

        if actual is None or actual.error is not None:
            raise KafkaConfigurationError(
                f"Missing or unavailable topic: {name}"
            )

        expected_partitions = set(
            range(topic["partitions"])
        )

        if set(actual.partitions) != expected_partitions:
            raise KafkaConfigurationError(
                f"Partition count mismatch: {name}"
            )

        for partition_id, partition in actual.partitions.items():

            if (
                partition.error is not None
                or partition.leader < 0
                or len(partition.replicas)
                    != config["replication_factor"]
                or partition.leader not in partition.isrs
            ):

                raise KafkaConfigurationError(
                    f"Unhealthy partition: {name}:{partition_id}"
                )

        actual_configs = futures[resource].result(
            timeout=15
        )

        expected_configs = {
            "cleanup.policy": "delete",
            "retention.ms": str(topic["retention_ms"]),
            "retention.bytes": str(topic["retention_bytes"]),
            "segment.bytes": str(config["segment_bytes"]),
            "min.insync.replicas": "1"
        }

        for key, expected in expected_configs.items():

            entry = actual_configs.get(key)

            observed = (
                entry.value if entry is not None else None
            )

            if observed != expected:
                raise KafkaConfigurationError(
                    f"Configuration mismatch: {name} | "
                    f"{key} | Expected: {expected} | "
                    f"Actual: {observed}"
                )

        results[name] = {
            "partitions": len(actual.partitions),
            "replication_factor": config["replication_factor"],
            "configuration": expected_configs,
            "status": "SUCCESS"
        }

        print("Validated topic:", name)

    return {
        "cluster_id": metadata.cluster_id,
        "validated_topics": len(results),
        "validated_partitions": sum(
            item["partitions"]
            for item in results.values()
        ),
        "topics": results,
        "status": "SUCCESS"
    }


def main():

    result = validate_topics()

    print("=" * 60)
    print(json.dumps(result, indent=4))
    print("KAFKA CONFIGURATION VALIDATION: PASSED")
    print("=" * 60)


if __name__ == "__main__":
    main()
