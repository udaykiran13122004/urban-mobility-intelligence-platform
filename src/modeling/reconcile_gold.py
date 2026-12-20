import argparse
import json
import time
import uuid

from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root
from src.processing.spark_session import get_spark_session

from src.modeling.read_silver import read_silver_trips

from src.modeling.build_dimensions import (
    configured_months_through,
    load_dimensions,
    validate_dimensions
)

from src.modeling.run_gold import (
    source_manifest_path,
    verify_gold_publication
)

from src.modeling.fact_trips import validate_fact_trips

from src.modeling.validate_marts import validate_marts

from src.modeling.gold_storage import (
    sha256_file,
    fingerprint,
    read_manifest,
    write_manifest
)


def reconcile_ride_ids(silver_frames, gold_frames):
    """Compare exact ride identities across all source months."""

    combined = None

    for label, frames in [
        ("SILVER", silver_frames),
        ("GOLD", gold_frames)
    ]:

        for frame in frames:

            ids = frame.select(
                "ride_id",
                "source_month",
                F.lit(label).alias("layer")
            )

            combined = (
                ids if combined is None
                else combined.unionByName(ids)
            )

    grouped = combined.groupBy("ride_id").agg(

        F.count_if(
            F.col("layer") == "SILVER"
        ).alias("silver_count"),

        F.count_if(
            F.col("layer") == "GOLD"
        ).alias("gold_count"),

        F.min("source_month").alias("minimum_month"),

        F.max("source_month").alias("maximum_month"),

        F.count_if(
            F.col("source_month").isNull()
        ).alias("missing_months")
    )

    result = grouped.agg(

        F.sum("silver_count").alias("silver_records"),

        F.sum("gold_count").alias("gold_records"),

        F.count_if(
            F.col("silver_count") > 0
        ).alias("unique_silver_ids"),

        F.count_if(
            F.col("gold_count") > 0
        ).alias("unique_gold_ids"),

        F.count_if(
            F.col("silver_count") > 1
        ).alias("duplicate_silver_ids"),

        F.count_if(
            F.col("gold_count") > 1
        ).alias("duplicate_gold_ids"),

        F.count_if(
            (F.col("silver_count") > 0)
            & (F.col("gold_count") == 0)
        ).alias("missing_gold_ids"),

        F.count_if(
            (F.col("gold_count") > 0)
            & (F.col("silver_count") == 0)
        ).alias("unexpected_gold_ids"),

        F.count_if(
            F.col("minimum_month")
            != F.col("maximum_month")
        ).alias("month_mismatch_ids"),

        F.count_if(
            F.col("ride_id").isNull()
            | (F.trim("ride_id") == "")
        ).alias("invalid_id_groups"),

        F.sum("missing_months").alias("missing_source_months")

    ).first().asDict()

    return result


def reconcile_gold(spark, months):

    config = load_config()["gold"]

    root = get_data_root()

    silver_frames = []
    gold_frames = []

    source_counts = {}

    monthly_results = {}

    for month in months:

        print("=" * 60)
        print("Reconciling published month:", month)

        silver, source_manifest = read_silver_trips(
            spark, month
        )

        source_counts[month] = (
            source_manifest["accepted_records"]
        )

        destination = (
            root
            / config["publications"]
            / f"source_month={month}"
        )

        publication = verify_gold_publication(
            destination,
            month,
            sha256_file(source_manifest_path(month))
        )

        version = publication["dimension_version"]

        dimension_path = (
            root
            / config["dimensions"]
            / f"version={version}"
        )

        dimension_manifest = read_manifest(
            dimension_path / "_manifest.json"
        )

        inputs = dimension_manifest["inputs"]

        if fingerprint(inputs) != version:
            raise ValueError("Dimension fingerprint mismatch")

        dimension_months = inputs["source_months"]

        if dimension_months != configured_months_through(month):
            raise ValueError("Dimension source-month mismatch")

        for period in dimension_months:

            if (
                inputs["silver_manifest_hashes"][period]
                != sha256_file(
                    source_manifest_path(period)
                )
            ):
                raise ValueError(
                    f"Dimension source changed: {period}"
                )

        dimensions = load_dimensions(
            spark,
            dimension_path
        )

        dimension_metrics = validate_dimensions(

            dimensions,

            dimension_months,

            sum(
                source_counts[period]
                for period in dimension_months
            )
        )

        if dimension_metrics != dimension_manifest["metrics"]:
            raise ValueError("Dimension metric mismatch")

        fact = spark.read.parquet(
            str(
                destination
                / config["facts"]
                / "fact_trips"
            )
        )

        fact_metrics = validate_fact_trips(
            fact, dimensions, source_manifest
        )

        if fact_metrics["status"] != "SUCCESS":
            raise ValueError("Fact reconciliation failed")

        if fact_metrics != publication["metrics"]["fact"]:
            raise ValueError("Published fact metrics changed")

        mart_metrics = validate_marts(
            spark,
            destination / config["marts"],
            fact,
            source_manifest
        )

        if mart_metrics != publication["metrics"]["marts"]:
            raise ValueError("Published mart metrics changed")

        silver_frames.append(silver)
        gold_frames.append(fact)

        monthly_results[month] = {

            "fact_records":
                fact_metrics["total_records"],

            "dimension_version": version,

            "dimension_metrics": dimension_metrics,

            "mart_records": {
                name: metrics["records"]
                for name, metrics in mart_metrics.items()
            },

            "status": "SUCCESS"
        }

        print("MONTHLY GOLD RECONCILIATION: PASSED")

    print("=" * 60)
    print("Executing global Silver-to-Gold ride ID comparison...")

    global_metrics = reconcile_ride_ids(
        silver_frames,
        gold_frames
    )

    expected = sum(source_counts.values())

    for metric in [
        "silver_records",
        "gold_records",
        "unique_silver_ids",
        "unique_gold_ids"
    ]:

        if global_metrics[metric] != expected:
            raise ValueError(f"Global reconciliation failed: {metric}")

    for metric in [
        "duplicate_silver_ids",
        "duplicate_gold_ids",
        "missing_gold_ids",
        "unexpected_gold_ids",
        "month_mismatch_ids",
        "invalid_id_groups",
        "missing_source_months"
    ]:

        if global_metrics[metric] != 0:
            raise ValueError(f"Global reconciliation failed: {metric}")

    return {

        "status": "SUCCESS",

        "expected_fact_records": expected,

        "monthly_results": monthly_results,

        "global_metrics": global_metrics
    }


def main():

    config = load_config()

    parser = argparse.ArgumentParser(
        description="Independently reconcile the Gold layer"
    )

    parser.add_argument(
        "--through-month",
        default=config["historical"]["incremental_month"]
    )

    args = parser.parse_args()

    run_id = uuid.uuid4().hex

    started = time.perf_counter()

    audit = {
        "run_id": run_id,
        "pipeline": "gold_reconciliation",
        "started_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": "RUNNING"
    }

    directory = (
        get_data_root()
        / config["storage"]["audit"]
        / "gold_reconciliation"
    )

    directory.mkdir(
        parents=True,
        exist_ok=True
    )

    spark = None

    try:

        months = configured_months_through(
            args.through_month
        )

        spark = get_spark_session(
            "IndependentGoldReconciliation"
        )

        spark.conf.set(
            "spark.sql.shuffle.partitions", "128"
        )

        spark.conf.set(
            "spark.sql.adaptive.coalescePartitions.enabled",
            "false"
        )

        result = reconcile_gold(
            spark, months
        )

        audit.update(result)

        print("=" * 60)
        print(json.dumps(result, indent=4))
        print("GLOBAL GOLD RECONCILIATION: PASSED")
        print("=" * 60)

    except (Exception, KeyboardInterrupt) as error:

        audit["status"] = "FAILED"
        audit["error_type"] = type(error).__name__
        audit["error"] = str(error)

        raise

    finally:

        audit["finished_at_utc"] = datetime.now(
            timezone.utc
        ).isoformat()

        audit["duration_seconds"] = round(
            time.perf_counter() - started, 2
        )

        path = directory / f"{run_id}.json"

        try:

            write_manifest(path, audit)

            print("Reconciliation audit:", path)

        finally:

            if spark is not None:
                spark.stop()


if __name__ == "__main__":
    main()
