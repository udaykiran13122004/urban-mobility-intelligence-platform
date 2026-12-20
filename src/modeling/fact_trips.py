from pyspark.sql import functions as F

from src.modeling.dim_station import make_station_key
from src.modeling.dim_bike_type import make_bike_type_key
from src.modeling.dim_membership import make_membership_key


def build_fact_trips(trips):
    """Transform accepted Silver trips into Gold fact records."""

    return trips.select(

        F.col("ride_id"),

        F.date_format(
            "trip_date", "yyyyMMdd"
        ).cast("int").alias("date_key"),

        make_station_key(
            F.col("start_station_id")
        ).alias("start_station_key"),

        make_station_key(
            F.col("end_station_id")
        ).alias("end_station_key"),

        make_bike_type_key(
            F.col("rideable_type")
        ).alias("bike_type_key"),

        make_membership_key(
            F.col("member_casual")
        ).alias("membership_key"),

        F.col("trip_hour"),

        F.col("duration_seconds"),

        F.col("duration_status"),

        F.col("quality_status"),

        F.col("started_at_local"),

        F.col("ended_at_local"),

        F.col("started_at_utc"),

        F.col("ended_at_utc"),

        F.col("warning_reasons"),

        F.col("source_month"),

        F.col("source_file")
    )


def validate_fact_trips(fact, dimensions, manifest):
    """Validate fact counts, measures and foreign keys."""

    month = manifest["source_month"]

    relationships = [
        ("date_key", "dim_date", "date_key"),

        (
            "start_station_key",
            "dim_station",
            "station_key"
        ),

        (
            "end_station_key",
            "dim_station",
            "station_key"
        ),

        (
            "bike_type_key",
            "dim_bike_type",
            "bike_type_key"
        ),

        (
            "membership_key",
            "dim_membership",
            "membership_key"
        )
    ]

    joined = fact

    for fact_key, dimension_name, dimension_key in relationships:

        marker = f"_matched_{fact_key}"

        keys = dimensions[dimension_name].select(
            F.col(dimension_key).alias(fact_key),

            F.lit(1).alias(marker)
        )

        joined = joined.join(
            F.broadcast(keys),
            on=fact_key,
            how="left"
        )

    metrics = [
        F.count("*").alias("total_records")
    ]

    for fact_key, _, _ in relationships:

        metrics.append(
            F.count_if(
                F.col(f"_matched_{fact_key}").isNull()
            ).alias(f"orphan_{fact_key}")
        )

    metrics.extend([

        F.count_if(
            F.col("ride_id").isNull()
            | (F.trim("ride_id") == "")
        ).alias("missing_ride_ids"),

        F.count_if(
            F.col("source_month").isNull()
            | (F.col("source_month") != month)
        ).alias("incorrect_source_month"),

        F.count_if(
            F.col("date_key").isNull()
            | (
                F.substring(
                    F.col("date_key").cast("string"),
                    1, 6
                ) != month
            )
        ).alias("incorrect_date_keys"),

        F.count_if(
            F.col("trip_hour").isNull()
            | ~F.col("trip_hour").between(0, 23)
        ).alias("invalid_trip_hours"),

        F.count_if(
            F.col("quality_status") == "ACCEPTED"
        ).alias("clean_records"),

        F.count_if(
            F.col("quality_status")
            == "ACCEPTED_WITH_WARNINGS"
        ).alias("warning_records"),

        F.count_if(
            F.col("duration_status") == "AMBIGUOUS_TIMESTAMP"
        ).alias("ambiguous_duration_records"),

        F.count_if(
            F.col("duration_seconds").isNotNull()
        ).alias("non_null_duration_records"),

        F.count_if(

            F.col("duration_status").isNull()

            | ~F.col("duration_status").isin(
                "VALID",
                "AMBIGUOUS_TIMESTAMP"
            )

            | (
                (F.col("duration_status") == "VALID")
                & (
                    F.col("duration_seconds").isNull()
                    | (F.col("duration_seconds") <= 0)
                )
            )

            | (
                (F.col("duration_status") == "AMBIGUOUS_TIMESTAMP")
                & F.col("duration_seconds").isNotNull()
            )

        ).alias("invalid_duration_records"),

        F.count_if(
            F.col("start_station_key") == "UNKNOWN"
        ).alias("unknown_start_stations"),

        F.count_if(
            F.col("end_station_key") == "UNKNOWN"
        ).alias("unknown_end_stations"),

        F.count_if(
            F.col("bike_type_key") == 0
        ).alias("unknown_bike_types"),

        F.count_if(
            F.col("membership_key") == 0
        ).alias("unknown_memberships")
    ])

    result = joined.agg(*metrics).first().asDict()

    result["source_month"] = month

    result["expected_records"] = manifest["accepted_records"]

    result["record_count_difference"] = (
        result["total_records"]
        - result["expected_records"]
    )

    failures = []

    if result["record_count_difference"] != 0:
        failures.append("Record reconciliation failed")

    for fact_key, _, _ in relationships:

        if result[f"orphan_{fact_key}"] != 0:
            failures.append(
                f"Orphan foreign key: {fact_key}"
            )

    for metric in [
        "missing_ride_ids",
        "incorrect_source_month",
        "incorrect_date_keys",
        "invalid_trip_hours",
        "invalid_duration_records",
        "unknown_bike_types",
        "unknown_memberships"
    ]:

        if result[metric] != 0:
            failures.append(metric)

    for metric in [
        "clean_records",
        "warning_records",
        "ambiguous_duration_records"
    ]:

        if result[metric] != manifest[metric]:
            failures.append(
                f"Manifest metric mismatch: {metric}"
            )

    result["status"] = (
        "FAILED" if failures else "SUCCESS"
    )

    result["failures"] = failures

    return result
