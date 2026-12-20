import argparse
import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root
from src.processing.spark_session import get_spark_session
from src.processing.read_bronze import read_bronze_trips
from src.processing.schemas import TRIP_COLUMNS


def is_missing(column):
    value = F.col(column)

    return value.isNull() | (F.trim(value) == "")


def profile_trips(spark, month):
    df, expected_rows = read_bronze_trips(spark, month)

    # Preserve local wall-clock timestamps during profiling.
    df = (
        df.withColumn(
            "_started",
            F.col("started_at").try_cast("timestamp_ntz")
        )
        .withColumn(
            "_ended",
            F.col("ended_at").try_cast("timestamp_ntz")
        )
    )

    coordinate_limits = {
        "start_lat": (-90, 90),
        "start_lng": (-180, 180),
        "end_lat": (-90, 90),
        "end_lng": (-180, 180)
    }

    metrics = [
        F.count("*").alias("total_records")
    ]

    # Profile missing values for every source column.
    for column in TRIP_COLUMNS:
        metrics.append(
            F.count_if(
                is_missing(column)
            ).alias(f"missing_{column}")
        )

    # Profile coordinate conversion and valid ranges.
    for column, (minimum, maximum) in coordinate_limits.items():
        value = F.col(column).try_cast("double")

        invalid = (
            ~is_missing(column)
            & (
                value.isNull()
                | F.isnan(value)
                | ~value.between(minimum, maximum)
            )
        )

        metrics.append(
            F.count_if(invalid).alias(f"invalid_{column}")
        )

    ride_type = F.lower(F.trim(F.col("rideable_type")))
    member_type = F.lower(F.trim(F.col("member_casual")))

    metrics.extend([
        F.count_if(
            ~is_missing("started_at")
            & F.col("_started").isNull()
        ).alias("invalid_started_at"),

        F.count_if(
            ~is_missing("ended_at")
            & F.col("_ended").isNull()
        ).alias("invalid_ended_at"),

        F.count_if(
            F.col("_ended") < F.col("_started")
        ).alias("negative_wall_clock_duration"),

        F.count_if(
            F.col("_ended") == F.col("_started")
        ).alias("zero_wall_clock_duration"),

        F.count_if(
            F.date_format("_started", "yyyyMM") != month
        ).alias("started_outside_source_month"),

        F.count_if(
            ride_type == "classic_bike"
        ).alias("classic_bike_records"),

        F.count_if(
            ride_type == "electric_bike"
        ).alias("electric_bike_records"),

        F.count_if(
            ride_type == "docked_bike"
        ).alias("docked_bike_records"),

        F.count_if(
            ~is_missing("rideable_type")
            & ~ride_type.isin(
                "classic_bike",
                "electric_bike",
                "docked_bike"
            )
        ).alias("other_rideable_type_records"),

        F.count_if(
            member_type == "member"
        ).alias("member_records"),

        F.count_if(
            member_type == "casual"
        ).alias("casual_records"),

        F.count_if(
            ~is_missing("member_casual")
            & ~member_type.isin("member", "casual")
        ).alias("other_member_type_records"),

        F.min("_started").cast("string").alias("earliest_start"),
        F.max("_started").cast("string").alias("latest_start"),
        F.min("_ended").cast("string").alias("earliest_end"),
        F.max("_ended").cast("string").alias("latest_end")
    ])

    result = df.agg(*metrics).first().asDict()

    result["source_month"] = month
    result["manifest_records"] = expected_rows

    result["record_count_difference"] = (
        result["total_records"] - expected_rows
    )

    result["status"] = (
        "SUCCESS"
        if result["record_count_difference"] == 0
        else "FAILED"
    )

    return result


def main():
    parser = argparse.ArgumentParser(
        description="Profile historical Bronze trip records"
    )

    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    spark = get_spark_session("HistoricalTripProfiling")

    try:
        result = profile_trips(spark, args.month)

        result["run_id"] = uuid.uuid4().hex
        result["profiled_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        config = load_config()

        audit_dir = (
            get_data_root()
            / config["storage"]["audit"]
            / "profiling"
        )

        audit_dir.mkdir(parents=True, exist_ok=True)

        destination = audit_dir / (
            f"{args.month}-{result['run_id']}.json"
        )

        destination.write_text(
            json.dumps(result, indent=4),
            encoding="utf-8"
        )

        print("=" * 60)
        print(json.dumps(result, indent=4))
        print("Profiling audit:", destination)
        print("=" * 60)

        if result["status"] != "SUCCESS":
            raise RuntimeError("Record count reconciliation failed")

        print("HISTORICAL DATA PROFILING: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
