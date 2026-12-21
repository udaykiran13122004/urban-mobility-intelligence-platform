import subprocess

from src.settings import load_config


def kafka_topics_command(config, arguments):
    """Execute the Kafka topic administration CLI."""

    command = [
        "docker",
        "exec",
        "-e",
        "KAFKA_HEAP_OPTS=-Xms64m -Xmx128m",
        config["container_name"],
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        config["internal_bootstrap_servers"],
        *arguments
    ]

    return subprocess.run(
        command,
        check=True,
        timeout=90
    )


def create_topics():

    config = load_config()["kafka"]

    for logical_name, topic in config["topics"].items():

        print(
            "Initializing topic:",
            topic["name"],
            flush=True
        )

        kafka_topics_command(
            config,
            [
                "--create",
                "--if-not-exists",
                "--topic",
                topic["name"],
                "--partitions",
                str(topic["partitions"]),
                "--replication-factor",
                str(config["replication_factor"]),
                "--config",
                "cleanup.policy=delete",
                "--config",
                f"retention.ms={topic['retention_ms']}",
                "--config",
                f"retention.bytes={topic['retention_bytes']}",
                "--config",
                f"segment.bytes={config['segment_bytes']}"
            ]
        )

    print("=" * 60)
    print("KAFKA TOPIC CREATION REQUESTS: COMPLETED")
    print("=" * 60)


def describe_topics():

    config = load_config()["kafka"]

    for topic in config["topics"].values():

        kafka_topics_command(
            config,
            [
                "--describe",
                "--topic",
                topic["name"]
            ]
        )


def main():

    from src.streaming.validate_topics import validate_topics

    create_topics()
    describe_topics()
    validate_topics()

    print("KAFKA TOPIC RECONCILIATION: PASSED")


if __name__ == "__main__":
    main()
