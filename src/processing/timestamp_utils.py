from decimal import Decimal

from pyspark.sql import functions as F


SOURCE_TIMEZONE = "America/New_York"

TIMESTAMP_PATTERN = (
    r"^\d{4}-\d{2}-\d{2} "
    r"\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?$"
)


def add_timestamp_fields(df, column_name):
    """Parse a New York local timestamp and detect DST ambiguity."""

    raw = F.trim(F.col(column_name))

    local_name = f"{column_name}_local"
    candidate_name = f"_{column_name}_utc_candidate"
    status_name = f"{column_name}_status"
    utc_name = f"{column_name}_utc"

    df = df.withColumn(
        local_name,
        F.when(
            raw.rlike(TIMESTAMP_PATTERN),
            raw.try_cast("timestamp_ntz")
        )
    )

    df = df.withColumn(
        candidate_name,
        F.convert_timezone(
            F.lit(SOURCE_TIMEZONE),
            F.lit("UTC"),
            F.col(local_name)
        )
    )

    local = F.col(local_name)
    candidate = F.col(candidate_name)

    round_trip = F.convert_timezone(
        F.lit("UTC"),
        F.lit(SOURCE_TIMEZONE),
        candidate
    )

    # Detect the repeated hour for modern New York DST rules.
    one_hour = F.expr("INTERVAL 1 HOUR")

    previous_candidate = F.convert_timezone(
        F.lit("UTC"),
        F.lit(SOURCE_TIMEZONE),
        candidate - one_hour
    )

    next_candidate = F.convert_timezone(
        F.lit("UTC"),
        F.lit(SOURCE_TIMEZONE),
        candidate + one_hour
    )

    ambiguous = (
        (previous_candidate == local)
        | (next_candidate == local)
    )

    df = df.withColumn(
        status_name,
        F.when(
            raw.isNull() | (raw == ""),
            "MISSING"
        )
        .when(
            local.isNull(),
            "INVALID_FORMAT"
        )
        .when(
            round_trip != local,
            "NONEXISTENT_LOCAL_TIME"
        )
        .when(
            ambiguous,
            "AMBIGUOUS_LOCAL_TIME"
        )
        .otherwise("VALID")
    )

    df = df.withColumn(
        utc_name,
        F.when(
            F.col(status_name) == "VALID",
            candidate.cast("timestamp_ltz")
        )
    )

    return df.drop(candidate_name)


def add_trip_timestamps(df):
    """Create local and UTC timestamps with duration quality flags."""

    if df.sparkSession.conf.get("spark.sql.session.timeZone") != "UTC":
        raise ValueError("Spark session timezone must be UTC")

    df = add_timestamp_fields(df, "started_at")
    df = add_timestamp_fields(df, "ended_at")

    elapsed_microseconds = F.timestamp_diff(
        "MICROSECOND",
        F.col("started_at_utc"),
        F.col("ended_at_utc")
    )

    df = df.withColumn(
        "duration_seconds",
        (
            elapsed_microseconds.cast("decimal(20,0)")
            / F.lit(Decimal("1000000"))
        ).cast("decimal(20,6)")
    )

    allowed = ["VALID", "AMBIGUOUS_LOCAL_TIME"]

    start_status = F.col("started_at_status")
    end_status = F.col("ended_at_status")

    df = df.withColumn(
        "duration_status",
        F.when(
            ~start_status.isin(allowed)
            | ~end_status.isin(allowed),
            "INVALID_TIMESTAMP"
        )
        .when(
            (start_status == "AMBIGUOUS_LOCAL_TIME")
            | (end_status == "AMBIGUOUS_LOCAL_TIME"),
            "AMBIGUOUS_TIMESTAMP"
        )
        .when(
            F.col("duration_seconds") <= 0,
            "NON_POSITIVE_DURATION"
        )
        .otherwise("VALID")
    )

    return df
