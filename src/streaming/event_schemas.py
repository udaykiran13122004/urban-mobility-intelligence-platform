from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    DoubleType,
    BooleanType,
    BinaryType,
    TimestampType,
    ArrayType
)


BRONZE_STREAM_SCHEMA = StructType([
    StructField("key", BinaryType()),
    StructField("value", BinaryType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("kafka_timestamp", TimestampType()),
    StructField("kafka_timestamp_type", IntegerType()),
    StructField("topic", StringType())
])


VEHICLE_TYPE_SCHEMA = StructType([
    StructField("vehicle_type_id", StringType()),
    StructField("count", LongType())
])


GBFS_DATA_SCHEMA = StructType([

    # Common station identity
    StructField("station_id", StringType()),

    # Station information
    StructField("name", StringType()),
    StructField("short_name", StringType()),
    StructField("region_id", StringType()),
    StructField("capacity", LongType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("is_charging", BooleanType()),

    # Station status
    StructField("num_bikes_available", LongType()),
    StructField("num_docks_available", LongType()),
    StructField("num_bikes_disabled", LongType()),
    StructField("num_docks_disabled", LongType()),
    StructField("num_ebikes_available", LongType()),
    StructField("num_scooters_available", LongType()),
    StructField("num_scooters_unavailable", LongType()),
    StructField("is_installed", BooleanType()),
    StructField("is_renting", BooleanType()),
    StructField("is_returning", BooleanType()),

    StructField(
        "vehicle_types_available",
        ArrayType(VEHICLE_TYPE_SCHEMA)
    ),

    StructField("last_reported", LongType()),
    StructField("station_reported_at_utc", StringType())
])


GBFS_EVENT_SCHEMA = StructType([

    StructField("schema_version", StringType()),
    StructField("source_system", StringType()),
    StructField("event_type", StringType()),
    StructField("gbfs_version", StringType()),

    StructField("source_last_updated", LongType()),
    StructField("source_updated_at_utc", StringType()),
    StructField("source_ttl_seconds", LongType()),

    StructField("ingested_at_utc", StringType()),
    StructField("snapshot_sha256", StringType()),
    StructField("record_index", LongType()),
    StructField("station_id", StringType()),

    StructField(
        "quality_flags",
        ArrayType(StringType())
    ),

    StructField("data", GBFS_DATA_SCHEMA),

    StructField("event_id", StringType()),

    # Dead-letter event attributes
    StructField("original_event_type", StringType()),
    StructField("error_type", StringType()),
    StructField("error_message", StringType()),

    # JSON parser diagnostics
    StructField("_corrupt_record", StringType())
])


CLASSIFIED_STREAM_SCHEMA = StructType([
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("kafka_timestamp", TimestampType()),
    StructField("kafka_timestamp_type", IntegerType()),
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("station_id", StringType()),
    StructField("quality_status", StringType()),
    StructField("warning_reasons", ArrayType(StringType())),
    StructField("event_time_utc", TimestampType()),
    StructField("producer_ingested_at_utc", TimestampType()),
    StructField("station_reported_at_utc", TimestampType()),
    StructField("event", GBFS_EVENT_SCHEMA)
])
