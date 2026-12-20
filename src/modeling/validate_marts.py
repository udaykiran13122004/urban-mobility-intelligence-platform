from calendar import monthrange
from decimal import Decimal

from pyspark.sql import functions as F

from src.modeling.analytical_marts import (
    ADDITIVE_COLUMNS
)


MART_GRAINS = {

    "mart_daily_demand": [
        "source_month", "date_key"
    ],

    "mart_hourly_demand": [
        "source_month", "date_key", "trip_hour"
    ],

    "mart_route_performance": [
        "source_month",
        "start_station_key",
        "end_station_key"
    ],

    "mart_bike_type_demand": [
        "source_month", "bike_type_key"
    ],

    "mart_membership_demand": [
        "source_month", "membership_key"
    ]
}


def validate_marts(spark, directory, fact, manifest):

    month = manifest["source_month"]
    expected = manifest["accepted_records"]
    ambiguous = manifest["ambiguous_duration_records"]

    fact_duration = fact.agg(
        F.sum(
            "duration_seconds"
        ).cast("string").alias("total")
    ).first()["total"]

    expected_duration = Decimal(
        fact_duration or "0"
    )

    results = {}

    for name, grain in MART_GRAINS.items():

        df = spark.read.parquet(
            str(directory / name)
        )

        expected_average = F.when(

            F.col("valid_duration_trip_count") > 0,

            (
                F.col("duration_seconds_sum")
                / F.col("valid_duration_trip_count")
            ).cast("decimal(20,6)")
        )

        metrics = df.agg(

            F.count("*").alias("records"),

            F.countDistinct(
                *grain
            ).alias("unique_records"),

            *[
                F.sum(column).cast(
                    "string" if column == "duration_seconds_sum"
                    else "long"
                ).alias(column)

                for column in ADDITIVE_COLUMNS
            ],

            F.count_if(
                F.col("source_month").isNull()
                | (F.col("source_month") != month)
            ).alias("incorrect_month"),

            F.count_if(
                ~F.col("average_duration_seconds").eqNullSafe(
                    expected_average
                )
            ).alias("invalid_average"),

            F.count_if(
                F.col("valid_duration_trip_count")
                + F.col("unknown_duration_trip_count")
                != F.col("trip_count")
            ).alias("invalid_counts")

        ).first().asDict()

        if metrics["records"] != metrics["unique_records"]:
            raise ValueError(f"Duplicate mart grain: {name}")

        if metrics["trip_count"] != expected:
            raise ValueError(f"Trip count mismatch: {name}")

        if metrics["valid_duration_trip_count"] != expected - ambiguous:
            raise ValueError(f"Valid duration mismatch: {name}")

        if metrics["unknown_duration_trip_count"] != ambiguous:
            raise ValueError(f"Unknown duration mismatch: {name}")

        if metrics["ambiguous_duration_trip_count"] != ambiguous:
            raise ValueError(f"Ambiguous duration mismatch: {name}")

        if metrics["warning_trip_count"] != manifest["warning_records"]:
            raise ValueError(f"Quality warning mismatch: {name}")

        if Decimal(metrics["duration_seconds_sum"]) != expected_duration:
            raise ValueError(f"Duration sum mismatch: {name}")

        for metric in [
            "incorrect_month",
            "invalid_average",
            "invalid_counts"
        ]:

            if metrics[metric] != 0:
                raise ValueError(f"{name}: {metric}")

        results[name] = metrics

        print("Validated mart:", name)

    expected_days = monthrange(
        int(month[:4]),
        int(month[4:])
    )[1]

    if results["mart_daily_demand"]["records"] != expected_days:
        raise ValueError("Daily calendar count mismatch")

    if (
        results["mart_hourly_demand"]["records"]
        != expected_days * 24
    ):
        raise ValueError("Hourly calendar count mismatch")

    stations = spark.read.parquet(
        str(directory / "mart_station_performance")
    )

    station_metrics = stations.agg(

        F.count("*").alias("records"),

        F.countDistinct(
            "source_month",
            "station_key"
        ).alias("unique_records"),

        F.sum(
            "departure_count"
        ).alias("departures"),

        F.sum(
            "arrival_count"
        ).alias("arrivals"),

        F.sum(
            "total_station_activity"
        ).alias("station_activity"),

        F.sum(
            "net_inflow"
        ).alias("net_inflow"),

        F.count_if(
            F.col("source_month").isNull()
            | (F.col("source_month") != month)
        ).alias("incorrect_month"),

        F.count_if(
            F.col("arrival_count")
            - F.col("departure_count")
            != F.col("net_inflow")
        ).alias("invalid_flows")

    ).first().asDict()

    if station_metrics["records"] != station_metrics["unique_records"]:
        raise ValueError("Duplicate station mart records")

    if station_metrics["departures"] != expected:
        raise ValueError("Departure reconciliation failed")

    if station_metrics["arrivals"] != expected:
        raise ValueError("Arrival reconciliation failed")

    if station_metrics["station_activity"] != expected * 2:
        raise ValueError("Station activity reconciliation failed")

    if (
        station_metrics["net_inflow"] != 0
        or station_metrics["incorrect_month"] != 0
        or station_metrics["invalid_flows"] != 0
    ):
        raise ValueError("Station flow validation failed")

    results["mart_station_performance"] = station_metrics

    print("Validated mart: mart_station_performance")

    return results
