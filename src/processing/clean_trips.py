from pyspark.sql import functions as F

from src.processing.schemas import TRIP_COLUMNS
from src.processing.timestamp_utils import add_trip_timestamps


def normalize_string(column):
    """Trim strings and convert empty values to null."""

    value = F.trim(F.col(column))

    return F.when(
        F.length(value) > 0,
        value
    )


def add_coordinate_quality(df):
    """Normalize coordinates and identify missing or invalid values."""

    limits = {
        "start_lat": (-90, 90),
        "start_lng": (-180, 180),
        "end_lat": (-90, 90),
        "end_lng": (-180, 180)
    }

    for column, (minimum, maximum) in limits.items():

        normalized = normalize_string(column)
        parsed = normalized.try_cast("double")

        valid = (
            parsed.isNotNull()
            & ~F.isnan(parsed)
            & parsed.between(minimum, maximum)
        )

        df = df.withColumn(
            f"{column}_status",
            F.when(
                normalized.isNull(), "MISSING"
            )
            .when(
                ~valid, "INVALID"
            )
            .otherwise("VALID")
        )

        df = df.withColumn(
            column,
            F.when(valid, parsed)
        )

    return df


def clean_trips(df):
    """Classify and normalize historical Bronze trip records."""

    # Preserve original source values for rejected-record investigation.
    df = df.withColumn(
        "raw_record",
        F.struct(*[F.col(column) for column in TRIP_COLUMNS])
    )

    string_columns = [
        "ride_id",
        "rideable_type",
        "start_station_id",
        "start_station_name",
        "end_station_id",
        "end_station_name",
        "member_casual"
    ]

    for column in string_columns:
        df = df.withColumn(
            column,
            normalize_string(column)
        )

    df = (
        df.withColumn(
            "rideable_type",
            F.lower(F.col("rideable_type"))
        )
        .withColumn(
            "member_casual",
            F.lower(F.col("member_casual"))
        )
    )

    df = add_coordinate_quality(df)
    df = add_trip_timestamps(df)

    missing_start_station = (
        F.col("start_station_id").isNull()
        | F.col("start_station_name").isNull()
    )

    missing_end_station = (
        F.col("end_station_id").isNull()
        | F.col("end_station_name").isNull()
    )

    coordinate_statuses = F.array(
        "start_lat_status",
        "start_lng_status",
        "end_lat_status",
        "end_lng_status"
    )

    valid_ride_types = [
        "classic_bike",
        "electric_bike",
        "docked_bike"
    ]

    rejection_reasons = F.array_compact(F.array(
        F.when(
            F.col("ride_id").isNull(),
            "MISSING_RIDE_ID"
        ),

        F.when(
            F.col("rideable_type").isNull()
            | ~F.col("rideable_type").isin(valid_ride_types),
            "INVALID_RIDEABLE_TYPE"
        ),

        F.when(
            F.col("member_casual").isNull()
            | ~F.col("member_casual").isin("member", "casual"),
            "INVALID_MEMBERSHIP_TYPE"
        ),

        F.when(
            F.col("duration_status") == "INVALID_TIMESTAMP",
            "INVALID_TIMESTAMP"
        ),

        F.when(
            F.col("duration_status") == "NON_POSITIVE_DURATION",
            "NON_POSITIVE_DURATION"
        )
    ))

    warning_reasons = F.array_compact(F.array(
        F.when(
            missing_start_station,
            "MISSING_START_STATION"
        ),

        F.when(
            missing_end_station,
            "MISSING_END_STATION"
        ),

        F.when(
            F.array_contains(coordinate_statuses, "MISSING"),
            "MISSING_COORDINATES"
        ),

        F.when(
            F.array_contains(coordinate_statuses, "INVALID"),
            "INVALID_COORDINATES"
        ),

        F.when(
            F.col("duration_status") == "AMBIGUOUS_TIMESTAMP",
            "AMBIGUOUS_TIMESTAMP"
        ),

        F.when(
            F.date_format("started_at_local", "yyyyMM")
            != F.col("source_month"),
            "SOURCE_MONTH_MISMATCH"
        )
    ))

    df = (
        df.withColumn("rejection_reasons", rejection_reasons)
        .withColumn("warning_reasons", warning_reasons)
        .withColumn(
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
        .withColumn(
            "trip_date",
            F.to_date("started_at_local")
        )
        .withColumn(
            "trip_hour",
            F.hour("started_at_local")
        )
        .withColumn(
            "trip_day_of_week",
            F.dayofweek("started_at_local")
        )
    )

    return df
