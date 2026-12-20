import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root
from src.processing.spark_session import get_spark_session
from src.processing.run_silver import (
    validate_source,
    validate_existing
)


def reconcile_month(spark, month):

    config = load_config()

    directory = (
        get_data_root()
        / config["storage"]["silver_trips"]
        / f"source_month={month}"
    )

    expected_rows, source_hash = validate_source(month)

    manifest = validate_existing(
        directory, month, expected_rows, source_hash
    )

    accepted = spark.read.parquet(
        str(directory / "accepted")
    )

    rejected = spark.read.parquet(
        str(directory / "rejected")
    )

    valid_duration = (
        (F.col("duration_status") == "VALID")
        & F.col("duration_seconds").isNotNull()
        & (F.col("duration_seconds") > 0)
        & F.col("started_at_utc").isNotNull()
        & F.col("ended_at_utc").isNotNull()
    )

    valid_ambiguous_duration = (
        (F.col("duration_status") == "AMBIGUOUS_TIMESTAMP")
        & F.col("duration_seconds").isNull()
        & (
            (F.col("started_at_status") == "AMBIGUOUS_LOCAL_TIME")
            | (F.col("ended_at_status") == "AMBIGUOUS_LOCAL_TIME")
        )
    )

    accepted_classification_valid = (
        (
            (F.col("quality_status") == "ACCEPTED")
            & (F.size("warning_reasons") == 0)
        )
        | (
            (F.col("quality_status") == "ACCEPTED_WITH_WARNINGS")
            & (F.size("warning_reasons") > 0)
        )
    ) & (F.size("rejection_reasons") == 0)

    fold_start = F.lit(
        "2026-11-01 01:00:00"
    ).cast("timestamp_ntz")

    fold_end = F.lit(
        "2026-11-01 02:00:00"
    ).cast("timestamp_ntz")

    start_in_fold = (
        (F.col("started_at_local") >= fold_start)
        & (F.col("started_at_local") < fold_end)
    )

    end_in_fold = (
        (F.col("ended_at_local") >= fold_start)
        & (F.col("ended_at_local") < fold_end)
    )

    result = accepted.agg(
        F.count("*").alias("accepted_records"),

        F.count_if(
            F.col("quality_status") == "ACCEPTED"
        ).alias("clean_records"),

        F.count_if(
            F.col("quality_status") == "ACCEPTED_WITH_WARNINGS"
        ).alias("warning_records"),

        F.count_if(
            F.col("duration_status") == "AMBIGUOUS_TIMESTAMP"
        ).alias("ambiguous_duration_records"),

        F.count_if(
            F.col("ride_id").isNull()
            | (F.trim("ride_id") == "")
        ).alias("missing_ride_ids"),

        F.count_if(
            ~F.coalesce(
                accepted_classification_valid,
                F.lit(False)
            )
        ).alias("invalid_classification_records"),

        F.count_if(
            ~F.coalesce(
                valid_duration | valid_ambiguous_duration,
                F.lit(False)
            )
        ).alias("invalid_duration_records"),

        F.count_if(
            ~F.col("source_month").eqNullSafe(month)
        ).alias("incorrect_source_month_records"),

        F.count_if(
            start_in_fold | end_in_fold
        ).alias("records_in_november_dst_window"),

        F.count_if(
            end_in_fold
            & ~start_in_fold
        ).alias("records_ending_only_in_dst_window")
    ).first().asDict()

    result["source_month"] = month
    result["source_records"] = expected_rows
    result["rejected_records"] = rejected.count()

    result["record_count_difference"] = (
        result["accepted_records"]
        + result["rejected_records"]
        - expected_rows
    )

    for field in [
        "accepted_records",
        "clean_records",
        "warning_records",
        "ambiguous_duration_records",
        "rejected_records"
    ]:
        if result[field] != manifest[field]:
            raise ValueError(f"Manifest metric mismatch: {field}")

    for field in [
        "missing_ride_ids",
        "invalid_classification_records",
        "invalid_duration_records",
        "incorrect_source_month_records",
        "record_count_difference"
    ]:
        if result[field] != 0:
            raise ValueError(f"Quality validation failed: {field}")

    if accepted.schema["ride_id"].dataType.simpleString() != "string":
        raise ValueError("Invalid ride ID data type")

    if (
        accepted.schema["duration_seconds"].dataType.simpleString()
        != "decimal(20,6)"
    ):
        raise ValueError("Invalid duration precision")

    result["status"] = "SUCCESS"

    return result, accepted.select("ride_id")


def main():

    config = load_config()

    months = [
        config["historical"]["baseline_month"],
        config["historical"]["incremental_month"]
    ]

    spark = get_spark_session("IndependentSilverReconciliation")

    report = {
        "run_id": uuid.uuid4().hex,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "months": []
    }

    try:
        spark.conf.set("spark.sql.shuffle.partitions", "64")
        spark.conf.set(
            "spark.sql.adaptive.coalescePartitions.enabled",
            "false"
        )

        all_ids = None

        for month in months:
            result, ids = reconcile_month(spark, month)

            report["months"].append(result)

            all_ids = (
                ids if all_ids is None
                else all_ids.unionByName(ids)
            )

        grouped = all_ids.groupBy("ride_id").count()

        global_metrics = grouped.agg(
            F.sum("count").alias("total_accepted_records"),
            F.count("*").alias("global_unique_ride_ids"),
            F.count_if(
                F.col("count") > 1
            ).alias("global_duplicate_ids")
        ).first().asDict()

        global_metrics["expected_accepted_records"] = sum(
            month["accepted_records"]
            for month in report["months"]
        )

        if (
            global_metrics["total_accepted_records"]
            != global_metrics["expected_accepted_records"]
        ):
            raise ValueError("Global accepted count mismatch")

        if global_metrics["global_duplicate_ids"] != 0:
            raise ValueError("Duplicate Silver ride IDs detected")

        report["global_metrics"] = global_metrics
        report["status"] = "SUCCESS"

        print("=" * 60)
        print(json.dumps(report, indent=4))
        print("INDEPENDENT SILVER RECONCILIATION: PASSED")
        print("=" * 60)

    except BaseException as error:
        report["status"] = "FAILED"
        report["error_type"] = type(error).__name__
        report["error"] = str(error)
        raise

    finally:
        report["finished_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        audit_dir = (
            get_data_root()
            / config["storage"]["audit"]
            / "silver_reconciliation"
        )

        audit_dir.mkdir(parents=True, exist_ok=True)

        path = audit_dir / f"{report['run_id']}.json"

        path.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8"
        )

        print("Reconciliation audit:", path)

        spark.stop()


if __name__ == "__main__":
    main()
