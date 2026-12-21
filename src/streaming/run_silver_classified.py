from pyspark.sql import functions as F

from src.settings import load_config, get_data_root

from src.streaming.event_schemas import BRONZE_STREAM_SCHEMA
from src.streaming.parse_events import parse_gbfs_records
from src.streaming.validate_events import classify_events
from src.streaming.file_pipeline import run_file_pipeline


def build_classified_stream(spark):

    config = load_config()["spark_streaming"]

    source = (
        get_data_root() / config["bronze_directory"]
    )

    if not (source / "_spark_metadata").is_dir():

        raise RuntimeError(
            "Validated streaming Bronze output is required"
        )

    bronze = (
        spark.readStream
        .schema(BRONZE_STREAM_SCHEMA)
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

    classified = classify_events(
        parse_gbfs_records(bronze)
    )

    return (
        classified
        .withColumn(
            "event_id",
            F.col("event.event_id")
        )
        .withColumn(
            "event_type",
            F.col("event.event_type")
        )
        .withColumn(
            "station_id",
            F.col("event.station_id")
        )
        .drop("message_json")
    )


def main():

    config = load_config()["spark_streaming"]

    root = get_data_root()

    run_file_pipeline(
        name="gbfs_silver_classified",
        output=root / config["silver_classified_directory"],
        checkpoint=root / config["silver_classified_checkpoint"],
        build_dataframe=build_classified_stream,
        partition_columns=["quality_status", "topic"]
    )

    print("STREAMING SILVER CLASSIFICATION: PASSED")


if __name__ == "__main__":
    main()
