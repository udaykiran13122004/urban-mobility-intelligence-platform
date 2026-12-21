from src.settings import load_config
from src.streaming.kafka_client import get_topic_name


def read_kafka_stream(spark):
    """Create a streaming source for configured GBFS topics."""

    config = load_config()

    settings = config["spark_streaming"]

    logical_names = settings["source_topics"]

    if not logical_names:
        raise ValueError("No streaming topics configured")

    if len(logical_names) != len(set(logical_names)):
        raise ValueError("Duplicate streaming source topics")

    approved = {
        "station_status",
        "station_information",
        "dead_letter"
    }

    if not set(logical_names).issubset(approved):
        raise ValueError("Unapproved GBFS streaming topic")

    topics = [
        get_topic_name(name)
        for name in logical_names
    ]

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            config["kafka"]["bootstrap_servers"]
        )
        .option(
            "subscribe",
            ",".join(topics)
        )
        .option(
            "startingOffsets",
            settings["starting_offsets"]
        )
        .option(
            "failOnDataLoss",
            str(settings["fail_on_data_loss"]).lower()
        )
        .option(
            "maxOffsetsPerTrigger",
            str(settings["max_offsets_per_trigger"])
        )
        .load()
        .selectExpr(
            "key",
            "value",
            "topic",
            "partition",
            "offset",
            "timestamp AS kafka_timestamp",
            "timestampType AS kafka_timestamp_type"
        )
    )
