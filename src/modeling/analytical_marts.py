from pyspark.sql import functions as F

from src.ingestion.download_trips import validate_month


COUNT_COLUMNS = [
    "trip_count",
    "valid_duration_trip_count",
    "unknown_duration_trip_count",
    "ambiguous_duration_trip_count",
    "warning_trip_count"
]

ADDITIVE_COLUMNS = COUNT_COLUMNS + [
    "duration_seconds_sum"
]


def aggregate_trip_metrics(fact, group_columns):
    """Aggregate common additive trip measures."""

    valid_duration = (
        (F.col("duration_status") == "VALID")
        & F.col("duration_seconds").isNotNull()
        & (F.col("duration_seconds") > 0)
    )

    result = fact.groupBy(*group_columns).agg(

        F.count("*").alias("trip_count"),

        F.count_if(
            valid_duration
        ).alias("valid_duration_trip_count"),

        F.count_if(
            F.col("duration_status") == "AMBIGUOUS_TIMESTAMP"
        ).alias("ambiguous_duration_trip_count"),

        F.count_if(
            F.col("quality_status") == "ACCEPTED_WITH_WARNINGS"
        ).alias("warning_trip_count"),

        F.sum(
            F.when(
                valid_duration,
                F.col("duration_seconds")
            ).otherwise(
                F.lit(0).cast("decimal(20,6)")
            )
        ).cast("decimal(30,6)").alias("duration_seconds_sum")
    )

    return result.withColumn(
        "unknown_duration_trip_count",

        F.col("trip_count")
        - F.col("valid_duration_trip_count")
    )


def add_average_duration(df):
    """Calculate a weighted average from additive measures."""

    return df.withColumn(
        "average_duration_seconds",

        F.when(
            F.col("valid_duration_trip_count") > 0,

            (
                F.col("duration_seconds_sum")
                / F.col("valid_duration_trip_count")
            ).cast("decimal(20,6)")
        )
    )


def build_hourly_demand(fact, date_dimension, month):
    """Build one reporting record per local date and hour."""

    validate_month(month)

    spark = fact.sparkSession

    dates = date_dimension.filter(
        F.substring(
            F.col("date_key").cast("string"),
            1, 6
        ) == month
    ).select("date_key")

    hours = spark.range(24).select(
        F.col("id").cast("int").alias("trip_hour")
    )

    calendar = dates.crossJoin(
        F.broadcast(hours)
    ).withColumn(
        "source_month",
        F.lit(month)
    )

    keys = [
        "source_month",
        "date_key",
        "trip_hour"
    ]

    aggregated = aggregate_trip_metrics(
        fact.filter(
            F.col("source_month") == month
        ),
        keys
    )

    hourly = calendar.join(
        aggregated,
        on=keys,
        how="left"
    )

    for column in COUNT_COLUMNS:

        hourly = hourly.withColumn(
            column,

            F.coalesce(
                F.col(column),
                F.lit(0).cast("long")
            )
        )

    hourly = hourly.withColumn(
        "duration_seconds_sum",

        F.coalesce(
            F.col("duration_seconds_sum"),
            F.lit(0).cast("decimal(30,6)")
        )
    )

    return add_average_duration(hourly).select(
        *keys,
        *ADDITIVE_COLUMNS,
        "average_duration_seconds"
    )


def build_daily_demand(hourly):
    """Roll up hourly additive measures into daily demand."""

    daily = hourly.groupBy(
        "source_month",
        "date_key"
    ).agg(*[
        F.sum(column).alias(column)
        for column in ADDITIVE_COLUMNS
    ])

    daily = daily.withColumn(
        "duration_seconds_sum",

        F.col("duration_seconds_sum").cast("decimal(30,6)")
    )

    return add_average_duration(daily)


def build_route_performance(fact):
    """Aggregate demand by directional station pair."""

    keys = [
        "source_month",
        "start_station_key",
        "end_station_key"
    ]

    routes = aggregate_trip_metrics(fact, keys)

    unknown_endpoint = (
        (F.col("start_station_key") == "UNKNOWN")
        | (F.col("end_station_key") == "UNKNOWN")
    )

    routes = routes.withColumn(
        "route_status",

        F.when(
            unknown_endpoint,
            "UNKNOWN_ENDPOINT"
        ).otherwise("KNOWN_STATIONS")
    )

    routes = routes.withColumn(
        "is_same_station",

        F.when(
            ~unknown_endpoint,

            F.col("start_station_key")
            == F.col("end_station_key")
        )
    )

    return add_average_duration(routes)


def build_station_performance(routes):
    """Derive station departures and arrivals from route demand."""

    endpoints = routes.select(

        "source_month",

        F.explode(
            F.array(

                F.struct(
                    F.col("start_station_key").alias("station_key"),

                    F.col("trip_count").alias("departures"),

                    F.lit(0).cast("long").alias("arrivals")
                ),

                F.struct(
                    F.col("end_station_key").alias("station_key"),

                    F.lit(0).cast("long").alias("departures"),

                    F.col("trip_count").alias("arrivals")
                )
            )
        ).alias("endpoint")

    ).select(
        "source_month",
        "endpoint.*"
    )

    stations = endpoints.groupBy(
        "source_month",
        "station_key"
    ).agg(

        F.sum("departures").alias("departure_count"),

        F.sum("arrivals").alias("arrival_count")
    )

    stations = stations.withColumn(
        "total_station_activity",

        F.col("departure_count")
        + F.col("arrival_count")
    )

    return stations.withColumn(
        "net_inflow",

        F.col("arrival_count")
        - F.col("departure_count")
    )


def build_bike_type_demand(fact):
    """Aggregate monthly demand by bicycle category."""

    result = aggregate_trip_metrics(
        fact,

        ["source_month", "bike_type_key"]
    )

    return add_average_duration(result)


def build_membership_demand(fact):
    """Aggregate monthly demand by rider membership."""

    result = aggregate_trip_metrics(
        fact,

        ["source_month", "membership_key"]
    )

    return add_average_duration(result)
