from pyspark.sql import functions as F

from src.settings import load_config, get_data_root

from src.streaming.event_schemas import CLASSIFIED_STREAM_SCHEMA
from src.streaming.file_pipeline import run_file_pipeline


def deduplicate_events(df, watermark):
    """Apply event-time bounded deduplication."""

    if not df.isStreaming:
        raise ValueError(
            "Stateful deduplication requires a streaming DataFrame"
        )

    return (
        df.withWatermark(
            "event_time_utc",
            watermark
        )
        .dropDuplicatesWithinWatermark([
            "event_id"
        ])
    )


def build_event_stream(spark):

    config = load_config()["spark_streaming"]

    source = (
        get_data_root()
        / config["silver_classified_directory"]
    )

    if not (source / "_spark_metadata").is_dir():

        raise RuntimeError(
            "Classified Silver output is required"
        )

    classified = (
        spark.readStream
        .schema(CLASSIFIED_STREAM_SCHEMA)
        .option(
            "maxFilesPerTrigger",
            str(config["max_files_per_trigger"])
        )
        .option(
            "maxFileAge",
            config["max_file_age"]
        )
        .option("cleanSource", "off")
        .parquet(str(source))
    )

    accepted = classified.filter(
        F.col("quality_status").isin(
            "ACCEPTED",
            "ACCEPTED_WITH_WARNINGS"
        )
    )

    unique = deduplicate_events(
        accepted,
        config["deduplication_watermark"]
    )

    return unique.select(
        "event_id",
        "event_type",
        "station_id",
        "event_time_utc",
        "producer_ingested_at_utc",
        "station_reported_at_utc",
        "quality_status",
        "warning_reasons",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
        "kafka_timestamp_type",
        F.col("event.schema_version").alias("schema_version"),
        F.col("event.gbfs_version").alias("gbfs_version"),
        F.col("event.source_system").alias("source_system"),
        F.col("event.source_last_updated").alias(
            "source_last_updated"
        ),
        F.col("event.source_ttl_seconds").alias(
            "source_ttl_seconds"
        ),
        F.col("event.snapshot_sha256").alias("snapshot_sha256"),
        F.col("event.record_index").alias("record_index"),
        F.col("event.data").alias("data"),
        F.to_date("event_time_utc").alias("event_date")
    )


def main():

    config = load_config()["spark_streaming"]

    root = get_data_root()

    run_file_pipeline(
        name="gbfs_silver_events",
        output=root / config["deduplicated_directory"],
        checkpoint=root / config["deduplicated_checkpoint"],
        build_dataframe=build_event_stream,
        partition_columns=["event_type", "event_date"]
    )

    print("STATEFUL SILVER DEDUPLICATION: PASSED")


if __name__ == "__main__":
    main()
