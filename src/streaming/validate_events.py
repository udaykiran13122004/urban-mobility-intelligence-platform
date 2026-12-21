from pyspark.sql import functions as F

from src.settings import load_config
from src.streaming.kafka_client import get_topic_name


def is_missing(column):
    return column.isNull() | (F.trim(column) == "")


def classify_events(df):
    """Classify parsed GBFS events without dropping records."""

    config = load_config()["gbfs"]

    max_skew = config["quality"]["max_future_skew_seconds"]

    e = lambda name: F.col(f"event.{name}")
    d = lambda name: F.col(f"event.data.{name}")

    status_topic = F.col("topic") == get_topic_name(
        "station_status"
    )

    information_topic = F.col("topic") == get_topic_name(
        "station_information"
    )

    dead_letter_topic = F.col("topic") == get_topic_name(
        "dead_letter"
    )

    expected_type = (
        F.when(status_topic, "station_status")
        .when(information_topic, "station_information")
    )

    rules = []

    def reject(condition, reason):
        rules.append(
            F.when(
                F.coalesce(condition, F.lit(False)),
                F.lit(reason)
            )
        )

    # Source and event identity validation.
    reject(
        expected_type.isNull()
        | ~e("event_type").eqNullSafe(expected_type),
        "TOPIC_EVENT_TYPE_MISMATCH"
    )

    reject(
        ~e("schema_version").eqNullSafe(F.lit("1.0")),
        "UNSUPPORTED_SCHEMA_VERSION"
    )

    reject(
        ~e("source_system").eqNullSafe(F.lit("citibike")),
        "INVALID_SOURCE_SYSTEM"
    )

    reject(
        ~e("gbfs_version").eqNullSafe(
            F.lit(config["expected_version"])
        ),
        "UNSUPPORTED_GBFS_VERSION"
    )

    for field in ["event_id", "snapshot_sha256"]:

        reject(
            e(field).isNull()
            | ~e(field).rlike(r"^[0-9a-f]{64}$"),
            f"INVALID_{field.upper()}"
        )

    reject(
        is_missing(e("station_id")),
        "MISSING_STATION_ID"
    )

    reject(
        ~F.col("message_key").eqNullSafe(e("station_id")),
        "KAFKA_KEY_MISMATCH"
    )

    reject(
        e("data").isNull()
        | ~d("station_id").eqNullSafe(e("station_id")),
        "STATION_ID_MISMATCH"
    )

    reject(
        e("record_index").isNull()
        | (e("record_index") < 0),
        "INVALID_RECORD_INDEX"
    )

    reject(
        e("source_ttl_seconds").isNull()
        | (e("source_ttl_seconds") < 0),
        "INVALID_SOURCE_TTL"
    )

    # Timestamp validation.
    reject(
        F.col("event_time_utc").isNull()
        | e("source_last_updated").isNull()
        | (e("source_last_updated") <= 0)
        | ~F.unix_seconds(
            F.col("event_time_utc")
        ).eqNullSafe(e("source_last_updated")),
        "INVALID_EVENT_TIME"
    )

    reject(
        F.col("producer_ingested_at_utc").isNull(),
        "INVALID_INGESTION_TIME"
    )

    reject(
        F.col("kafka_timestamp").isNull(),
        "MISSING_KAFKA_TIMESTAMP"
    )

    reject(
        (
            F.unix_seconds("event_time_utc")
            - F.unix_seconds("producer_ingested_at_utc")
        ) > max_skew,
        "FUTURE_SOURCE_TIMESTAMP"
    )

    reject(
        (
            F.unix_seconds("event_time_utc")
            - F.unix_seconds("kafka_timestamp")
        ) > max_skew,
        "EVENT_TIME_EXCEEDS_KAFKA_TIME"
    )

    reject(
        e("quality_flags").isNull()
        | F.exists(
            e("quality_flags"),
            lambda flag: is_missing(flag)
        ),
        "INVALID_QUALITY_FLAGS"
    )

    # Required station status measures.
    for field in [
        "num_bikes_available",
        "num_docks_available"
    ]:

        reject(
            status_topic & (
                d(field).isNull() | (d(field) < 0)
            ),
            f"INVALID_{field.upper()}"
        )

    # Optional station status measures.
    for field in [
        "num_bikes_disabled",
        "num_docks_disabled",
        "num_ebikes_available",
        "num_scooters_available",
        "num_scooters_unavailable"
    ]:

        reject(
            status_topic
            & d(field).isNotNull()
            & (d(field) < 0),
            f"INVALID_{field.upper()}"
        )

    for field in [
        "is_installed",
        "is_renting",
        "is_returning"
    ]:

        reject(
            status_topic & d(field).isNull(),
            f"MISSING_{field.upper()}"
        )

    reject(
        status_topic & F.exists(
            d("vehicle_types_available"),
            lambda vehicle: (
                vehicle.isNull()
                | is_missing(vehicle["vehicle_type_id"])
                | vehicle["count"].isNull()
                | (vehicle["count"] < 0)
            )
        ),
        "INVALID_VEHICLE_TYPE_COUNTS"
    )

    reject(
        status_topic
        & d("station_reported_at_utc").isNotNull()
        & (
            F.col("station_reported_at_utc").isNull()
            | ~F.unix_seconds(
                "station_reported_at_utc"
            ).eqNullSafe(d("last_reported"))
        ),
        "INVALID_STATION_REPORT_TIME"
    )

    # Station information validation.
    reject(
        information_topic & is_missing(d("name")),
        "MISSING_STATION_NAME"
    )

    reject(
        information_topic & (d("capacity") < 0),
        "INVALID_STATION_CAPACITY"
    )

    for field, minimum, maximum in [
        ("lat", -90, 90),
        ("lon", -180, 180)
    ]:

        reject(
            information_topic & (
                d(field).isNull()
                | F.isnan(d(field))
                | ~d(field).between(minimum, maximum)
            ),
            f"INVALID_STATION_{field.upper()}"
        )

    reasons = F.filter(
        F.array(*rules),
        lambda reason: reason.isNotNull()
    )

    result = df.withColumn(
        "rejection_reasons",
        F.when(
            F.col("parse_status") != "PARSED",
            F.array(F.col("parse_status"))
        )
        .when(
            dead_letter_topic,
            F.array(F.lit("UPSTREAM_DEAD_LETTER"))
        )
        .otherwise(reasons)
    )

    result = result.withColumn(
        "warning_reasons",
        F.coalesce(
            e("quality_flags"),
            F.array().cast("array<string>")
        )
    )

    return result.withColumn(
        "quality_status",
        F.when(
            F.size("rejection_reasons") > 0,
            "REJECTED"
        )
        .when(
            F.size("warning_reasons") > 0,
            "ACCEPTED_WITH_WARNINGS"
        )
        .otherwise("ACCEPTED")
    )
