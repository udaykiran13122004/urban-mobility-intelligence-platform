from pyspark.sql import functions as F

from src.settings import load_config, get_data_root

from src.serving.availability_source import (
    read_availability_source
)

from src.streaming.availability_mart import (
    build_availability_mart
)


def collect_event_metrics(frame):

    metrics = frame.agg(
        F.count("*").alias("silver_events"),
        F.count("event_id").alias("nonnull_event_ids"),
        F.countDistinct("event_id").alias("unique_event_ids"),
        F.count_if(
            F.col("event_id").isNull()
            | (F.trim("event_id") == "")
        ).alias("invalid_event_ids")
    ).first().asDict()

    metrics["duplicate_event_ids"] = (
        metrics["nonnull_event_ids"]
        - metrics["unique_event_ids"]
    )

    return metrics


def reconcile_availability(silver, latest):

    expected = build_availability_mart(silver)

    actual = latest.select(*expected.columns)

    missing = expected.exceptAll(actual).count()

    unexpected = actual.exceptAll(expected).count()

    return {
        "missing_availability_rows": missing,
        "unexpected_availability_rows": unexpected,
        "availability_reconciliation_difference": (
            missing + unexpected
        )
    }


def collect_availability_metrics(latest):

    valid_key = (
        F.col("station_id").isNotNull()
        & F.col("window_start_utc").isNotNull()
    )

    metrics = latest.agg(
        F.count("*").alias("availability_rows"),
        F.count_if(valid_key).alias("nonnull_window_keys"),
        F.countDistinct(
            "station_id", "window_start_utc"
        ).alias("unique_station_windows"),
        F.count_if(
            ~valid_key | (F.trim("station_id") == "")
        ).alias("invalid_station_windows"),
        F.sum("total_observations").alias("status_observations"),
        F.sum("fresh_observations").alias("fresh_observations"),
        F.sum("bike_shortage_observations").alias("bike_shortages"),
        F.sum("dock_shortage_observations").alias("dock_shortages")
    ).first().asDict()

    metrics["duplicate_station_windows"] = (
        metrics["nonnull_window_keys"]
        - metrics["unique_station_windows"]
    )

    return metrics


def collect_streaming_metrics(spark):

    config = load_config()["spark_streaming"]

    root = get_data_root()

    bronze = spark.read.parquet(
        str(root / config["bronze_directory"])
    )

    classified = spark.read.parquet(
        str(root / config["silver_classified_directory"])
    )

    silver = spark.read.parquet(
        str(root / config["deduplicated_directory"])
    )

    latest, source = read_availability_source(spark)

    metrics = collect_event_metrics(silver)

    metrics["bronze_records"] = bronze.count()

    metrics["classified_records"] = classified.count()

    metrics["bronze_classified_difference"] = abs(
        metrics["bronze_records"]
        - metrics["classified_records"]
    )

    metrics.update(
        collect_availability_metrics(latest)
    )

    metrics.update(
        reconcile_availability(silver, latest)
    )

    metrics["availability_manifest_difference"] = abs(
        metrics["availability_rows"]
        - source["expected_rows"]
    )

    return {
        "source": source,
        "metrics": metrics
    }
