from functools import partial

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    DateType
)

from src.settings import load_config, get_data_root
from src.streaming.event_schemas import GBFS_DATA_SCHEMA
from src.streaming.availability_mart import build_availability_mart
from src.streaming.revision_sink import publish_revision
from src.streaming.file_pipeline import run_file_pipeline


AVAILABILITY_INPUT_SCHEMA = StructType([
    StructField("event_type", StringType()),
    StructField("event_date", DateType()),
    StructField("station_id", StringType()),
    StructField("event_time_utc", TimestampType()),
    StructField("station_reported_at_utc", TimestampType()),
    StructField("data", GBFS_DATA_SCHEMA)
])


def build_availability_stream(spark):

    config = load_config()["spark_streaming"]

    source = (
        get_data_root()
        / config["deduplicated_directory"]
    )

    if not (source / "_spark_metadata").is_dir():
        raise RuntimeError("Silver event output is required")

    stream = (
        spark.readStream
        .schema(AVAILABILITY_INPUT_SCHEMA)
        .option(
            "maxFilesPerTrigger",
            str(config["max_files_per_trigger"])
        )
        .option("maxFileAge", config["max_file_age"])
        .option("cleanSource", "off")
        .parquet(str(source))
    )

    return build_availability_mart(stream)


def main():

    config = load_config()["spark_streaming"]

    root = get_data_root()

    output = root / config["availability_mart_directory"]

    checkpoint = root / config["availability_checkpoint"]

    policy = {
        "version": "availability-v1",
        "source": str(
            root / config["deduplicated_directory"]
        ),
        "window": config["availability_window"],
        "watermark": config["availability_watermark"],
        "fresh_seconds": config["availability_fresh_seconds"]
    }

    writer = partial(
        publish_revision,
        output=output,
        checkpoint=checkpoint,
        policy=policy,
        compression=config["compression"]
    )

    run_file_pipeline(
        name="station_availability",
        output=output,
        checkpoint=checkpoint,
        build_dataframe=build_availability_stream,
        partition_columns=[],
        batch_writer=writer
    )

    print("STREAMING AVAILABILITY MART: PASSED")


if __name__ == "__main__":
    main()
