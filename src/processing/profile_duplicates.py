import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root
from src.processing.spark_session import get_spark_session
from src.processing.read_bronze import read_bronze_trips


def profile_duplicates(spark):

    config = load_config()

    baseline = config["historical"]["baseline_month"]
    incremental = config["historical"]["incremental_month"]

    # Use smaller shuffle partitions for this high-cardinality workload.
    spark.conf.set("spark.sql.shuffle.partitions", "64")
    spark.conf.set(
        "spark.sql.adaptive.coalescePartitions.enabled",
        "false"
    )

    baseline_df, baseline_expected = read_bronze_trips(
        spark, baseline
    )

    incremental_df, incremental_expected = read_bronze_trips(
        spark, incremental
    )

    # Shuffle only the columns required for duplicate analysis.
    combined = (
        baseline_df.select("ride_id", "source_month")
        .unionByName(
            incremental_df.select("ride_id", "source_month")
        )
    )

    normalized = F.trim(F.col("ride_id"))

    combined = combined.withColumn(
        "ride_id",
        F.when(
            F.length(normalized) > 0,
            normalized
        )
    )

    grouped = combined.groupBy("ride_id").agg(
        F.count_if(
            F.col("source_month") == baseline
        ).alias("baseline_count"),

        F.count_if(
            F.col("source_month") == incremental
        ).alias("incremental_count")
    )

    valid_id = F.col("ride_id").isNotNull()

    baseline_count = F.col("baseline_count")
    incremental_count = F.col("incremental_count")

    total_count = baseline_count + incremental_count

    result = grouped.agg(
        F.sum(baseline_count).alias("baseline_records"),

        F.sum(incremental_count).alias("incremental_records"),

        F.count_if(
            valid_id & (baseline_count > 0)
        ).alias("baseline_unique_ride_ids"),

        F.count_if(
            valid_id & (incremental_count > 0)
        ).alias("incremental_unique_ride_ids"),

        F.count_if(
            valid_id & (baseline_count > 1)
        ).alias("baseline_duplicate_ids"),

        F.count_if(
            valid_id & (incremental_count > 1)
        ).alias("incremental_duplicate_ids"),

        F.count_if(
            valid_id
            & (baseline_count > 0)
            & (incremental_count > 0)
        ).alias("cross_month_duplicate_ids"),

        F.count_if(
            valid_id
        ).alias("global_unique_ride_ids"),

        F.count_if(
            valid_id & (total_count > 1)
        ).alias("global_duplicate_ids"),

        F.sum(
            F.when(
                valid_id & (total_count > 1),
                total_count - 1
            ).otherwise(0)
        ).alias("duplicate_rows_beyond_first"),

        F.sum(
            F.when(
                ~valid_id, total_count
            ).otherwise(0)
        ).alias("missing_ride_id_records")

    ).first().asDict()

    result["baseline_month"] = baseline
    result["incremental_month"] = incremental

    result["expected_records"] = (
        baseline_expected + incremental_expected
    )

    result["total_records"] = (
        result["baseline_records"]
        + result["incremental_records"]
    )

    result["record_count_difference"] = (
        result["total_records"] - result["expected_records"]
    )

    result["status"] = (
        "SUCCESS"
        if result["record_count_difference"] == 0
        else "FAILED"
    )

    return result


def main():

    spark = get_spark_session("ExactDuplicateProfiling")

    try:
        result = profile_duplicates(spark)

        result["run_id"] = uuid.uuid4().hex
        result["profiled_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        config = load_config()

        audit_dir = (
            get_data_root()
            / config["storage"]["audit"]
            / "duplicates"
        )

        audit_dir.mkdir(parents=True, exist_ok=True)

        destination = audit_dir / (
            f"{result['run_id']}.json"
        )

        destination.write_text(
            json.dumps(result, indent=4),
            encoding="utf-8"
        )

        print("=" * 60)
        print(json.dumps(result, indent=4))
        print("Duplicate profiling audit:", destination)
        print("=" * 60)

        if result["status"] != "SUCCESS":
            raise RuntimeError("Record reconciliation failed")

        print("EXACT DUPLICATE PROFILING: PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
