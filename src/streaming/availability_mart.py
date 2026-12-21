from pyspark.sql import functions as F

from src.settings import load_config


def build_availability_mart(df):

    config = load_config()["spark_streaming"]

    status = df.filter(
        F.col("event_type") == "station_status"
    )

    if status.isStreaming:

        status = status.withWatermark(
            "event_time_utc",
            config["availability_watermark"]
        )

    report_age = (
        F.unix_seconds("event_time_utc")
        - F.unix_seconds("station_reported_at_utc")
    )

    fresh = F.coalesce(
        report_age.between(
            0,
            config["availability_fresh_seconds"]
        ),
        F.lit(False)
    )

    rentable = F.coalesce(
        fresh
        & F.col("data.is_installed")
        & F.col("data.is_renting"),
        F.lit(False)
    )

    returnable = F.coalesce(
        fresh
        & F.col("data.is_installed")
        & F.col("data.is_returning"),
        F.lit(False)
    )

    bikes = F.col("data.num_bikes_available")

    docks = F.col("data.num_docks_available")

    aggregated = status.groupBy(
        F.window(
            "event_time_utc",
            config["availability_window"]
        ).alias("window"),
        "station_id"
    ).agg(

        F.count("*").alias("total_observations"),

        F.count_if(fresh).alias("fresh_observations"),

        F.count_if(~fresh).alias("non_fresh_observations"),

        F.count_if(rentable).alias("rentable_observations"),

        F.count_if(returnable).alias("returnable_observations"),

        F.count_if(
            rentable & (bikes == 0)
        ).alias("bike_shortage_observations"),

        F.count_if(
            returnable & (docks == 0)
        ).alias("dock_shortage_observations"),

        F.avg(
            F.when(rentable, bikes)
        ).alias("avg_available_bikes"),

        F.avg(
            F.when(returnable, docks)
        ).alias("avg_available_docks"),

        F.min(
            F.when(rentable, bikes)
        ).alias("min_available_bikes"),

        F.max(
            F.when(rentable, bikes)
        ).alias("max_available_bikes"),

        F.min(
            F.when(returnable, docks)
        ).alias("min_available_docks"),

        F.max(
            F.when(returnable, docks)
        ).alias("max_available_docks"),

        F.max("event_time_utc").alias(
            "latest_observation_utc"
        )
    )

    return (
        aggregated
        .withColumn(
            "bike_shortage_rate",
            F.try_divide(
                "bike_shortage_observations",
                "rentable_observations"
            )
        )
        .withColumn(
            "dock_shortage_rate",
            F.try_divide(
                "dock_shortage_observations",
                "returnable_observations"
            )
        )
        .withColumn(
            "window_start_utc",
            F.col("window.start")
        )
        .withColumn(
            "window_end_utc",
            F.col("window.end")
        )
        .drop("window")
    )


def read_latest_availability(spark, path):

    from pyspark.sql.window import Window

    revisions = spark.read.parquet(str(path))

    ordered = Window.partitionBy(
        "station_id",
        "window_start_utc"
    ).orderBy(
        F.col("batch_id").cast("long").desc()
    )

    return (
        revisions.withColumn(
            "_revision_rank",
            F.row_number().over(ordered)
        )
        .filter(F.col("_revision_rank") == 1)
        .drop("_revision_rank")
    )
