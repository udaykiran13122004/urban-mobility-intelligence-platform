from pyspark.sql import functions as F

from src.streaming.event_schemas import GBFS_EVENT_SCHEMA


def parse_gbfs_records(df):
    """Decode and parse messages while preserving raw bytes."""

    if df.sparkSession.conf.get(
        "spark.sql.session.timeZone"
    ) != "UTC":
        raise ValueError("Streaming session timezone must be UTC")

    parsed = (
        df.withColumn(
            "message_key",
            F.try_validate_utf8(
                F.col("key").cast("string")
            )
        )
        .withColumn(
            "message_json",
            F.try_validate_utf8(
                F.col("value").cast("string")
            )
        )
        .withColumn(
            "event",
            F.from_json(
                F.col("message_json"),
                GBFS_EVENT_SCHEMA,
                {
                    "mode": "PERMISSIVE",
                    "columnNameOfCorruptRecord": "_corrupt_record",
                    "allowSingleQuotes": "false",
                    "allowNonNumericNumbers": "false"
                }
            )
        )
    )

    parsed = parsed.withColumn(
        "parse_status",
        F.when(
            F.col("value").isNull(),
            "NULL_PAYLOAD"
        )
        .when(
            F.col("message_json").isNull(),
            "INVALID_UTF8"
        )
        .when(
            F.col("event").isNull()
            | F.col("event._corrupt_record").isNotNull(),
            "JSON_PARSE_ERROR"
        )
        .otherwise("PARSED")
    )

    parsed = (
        parsed.withColumn(
            "event_time_utc",
            F.col(
                "event.source_updated_at_utc"
            ).try_cast("timestamp_ltz")
        )
        .withColumn(
            "producer_ingested_at_utc",
            F.col(
                "event.ingested_at_utc"
            ).try_cast("timestamp_ltz")
        )
        .withColumn(
            "station_reported_at_utc",
            F.col(
                "event.data.station_reported_at_utc"
            ).try_cast("timestamp_ltz")
        )
    )

    return parsed
