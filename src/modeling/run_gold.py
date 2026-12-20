import argparse
import json
import re
import tempfile
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from src.settings import load_config, get_data_root

from src.processing.spark_session import get_spark_session

from src.modeling.read_silver import get_silver_inventory

from src.modeling.build_dimensions import (
    configured_months_through,
    publish_dimensions,
    load_dimensions
)

from src.modeling.fact_trips import (
    build_fact_trips,
    validate_fact_trips
)

from src.modeling.analytical_marts import (
    build_hourly_demand,
    build_daily_demand,
    build_route_performance,
    build_station_performance,
    build_bike_type_demand,
    build_membership_demand
)

from src.modeling.validate_marts import validate_marts

from src.modeling.gold_storage import (
    sha256_file,
    parquet_inventory,
    verify_inventory,
    require_disk_space,
    write_manifest,
    read_manifest
)


def utc_now():

    return datetime.now(
        timezone.utc
    ).isoformat()


def source_manifest_path(month):

    config = load_config()

    return (
        get_data_root()
        / config["storage"]["silver_trips"]
        / f"source_month={month}"
        / "_manifest.json"
    )


def verify_gold_publication(destination, month, source_hash):

    config = load_config()["gold"]

    manifest = read_manifest(
        destination / "_manifest.json"
    )

    if (
        manifest["pipeline_version"] != config["pipeline_version"]
        or manifest["source_month"] != month
        or manifest["source_manifest_sha256"] != source_hash
    ):
        raise ValueError(
            "Existing Gold publication input mismatch"
        )

    version = manifest["dimension_version"]

    if not re.fullmatch(r"[0-9a-f]{64}", version):
        raise ValueError("Invalid dimension version")

    dimension_path = (
        get_data_root()
        / config["dimensions"]
        / f"version={version}"
    )

    dimension_manifest_path = (
        dimension_path / "_manifest.json"
    )

    if (
        sha256_file(dimension_manifest_path)
        != manifest["dimension_manifest_sha256"]
    ):
        raise ValueError("Dimension manifest checksum mismatch")

    dimension_manifest = read_manifest(
        dimension_manifest_path
    )

    if (
        dimension_manifest["dimension_version"] != version
        or month not in dimension_manifest["inputs"]["source_months"]
    ):
        raise ValueError("Dimension version mismatch")

    verify_inventory(
        dimension_path,
        dimension_manifest["files"]
    )

    verify_inventory(
        destination,
        manifest["files"]
    )

    return manifest


def write_table(df, path, small=False):

    config = load_config()["gold"]

    print("Writing table:", path.name)

    if small:
        df = df.coalesce(1)

    df.write.mode("errorifexists").option(
        "maxRecordsPerFile", 500000
    ).parquet(
        str(path),
        compression=config["compression"]
    )


def run_gold(month):

    config = load_config()["gold"]
    root = get_data_root()

    run_id = uuid.uuid4().hex

    started = time.perf_counter()

    audit = {
        "run_id": run_id,
        "pipeline": "gold_analytical_processing",
        "source_month": month,
        "started_at_utc": utc_now(),
        "status": "RUNNING",
        "stage": "source_validation"
    }

    audit_dir = root / config["audit_dir"]

    audit_dir.mkdir(parents=True, exist_ok=True)

    spark = None

    try:

        months = configured_months_through(month)

        source_path = source_manifest_path(month)

        source_hash = sha256_file(source_path)

        paths, source_manifest = get_silver_inventory(month)

        if sha256_file(source_path) != source_hash:
            raise RuntimeError("Silver manifest changed during validation")

        destination = (
            root
            / config["publications"]
            / f"source_month={month}"
        )

        if destination.exists():

            audit["stage"] = "replay_validation"

            manifest = verify_gold_publication(
                destination,
                month,
                source_hash
            )

            audit["status"] = "SUCCESS"
            audit["publication_status"] = "SKIPPED"
            audit["metrics"] = manifest["metrics"]

            return manifest, "SKIPPED"

        # Ensure configured earlier months have been published
        # and their Silver source fingerprints remain unchanged.
        for prior_month in months[:-1]:

            prior_path = (
                root
                / config["publications"]
                / f"source_month={prior_month}"
                / "_manifest.json"
            )

            prior = read_manifest(prior_path)

            if (
                prior["source_manifest_sha256"]
                != sha256_file(
                    source_manifest_path(prior_month)
                )
            ):
                raise ValueError(
                    f"Earlier source month changed: {prior_month}"
                )

        require_disk_space()

        spark = get_spark_session(
            "GoldIncrementalProcessing"
        )

        spark.conf.set(
            "spark.sql.shuffle.partitions", "64"
        )

        spark.conf.set(
            "spark.sql.adaptive.coalescePartitions.enabled",
            "false"
        )

        audit["stage"] = "dimension_publication"

        dimension_path, dimension_manifest, dimension_status = (
            publish_dimensions(spark, months)
        )

        audit["dimension_status"] = dimension_status

        dimensions = load_dimensions(
            spark, dimension_path
        )

        dimension_manifest_hash = sha256_file(
            dimension_path / "_manifest.json"
        )

        work_dir = root / config["work_dir"]

        work_dir.mkdir(parents=True, exist_ok=True)

        with tempfile.TemporaryDirectory(
            dir=work_dir,
            prefix=f"gold-{month}-"
        ) as temporary:

            staging = Path(temporary) / "publication"

            staging.mkdir()

            facts = staging / config["facts"]
            marts = staging / config["marts"]

            facts.mkdir()
            marts.mkdir()

            audit["stage"] = "fact_construction"

            trips = spark.read.parquet(*paths)

            fact = build_fact_trips(trips)

            fact_path = facts / "fact_trips"

            write_table(fact, fact_path)

            fact = spark.read.parquet(
                str(fact_path)
            )

            audit["stage"] = "fact_validation"

            fact_metrics = validate_fact_trips(
                fact, dimensions, source_manifest
            )

            if fact_metrics["status"] != "SUCCESS":

                raise RuntimeError(
                    f"Fact validation failed: {fact_metrics}"
                )

            audit["stage"] = "mart_construction"

            hourly_path = marts / "mart_hourly_demand"

            write_table(
                build_hourly_demand(
                    fact,
                    dimensions["dim_date"],
                    month
                ),
                hourly_path,
                small=True
            )

            hourly = spark.read.parquet(
                str(hourly_path)
            )

            write_table(
                build_daily_demand(hourly),
                marts / "mart_daily_demand",
                small=True
            )

            require_disk_space()

            route_path = marts / "mart_route_performance"

            write_table(
                build_route_performance(fact),
                route_path
            )

            routes = spark.read.parquet(
                str(route_path)
            )

            write_table(
                build_station_performance(routes),
                marts / "mart_station_performance",
                small=True
            )

            write_table(
                build_bike_type_demand(fact),
                marts / "mart_bike_type_demand",
                small=True
            )

            write_table(
                build_membership_demand(fact),
                marts / "mart_membership_demand",
                small=True
            )

            audit["stage"] = "mart_validation"

            mart_metrics = validate_marts(
                spark,
                marts,
                fact,
                source_manifest
            )

            if sha256_file(source_path) != source_hash:
                raise RuntimeError("Silver manifest changed during processing")

            if sha256_file(
                dimension_path / "_manifest.json"
            ) != dimension_manifest_hash:
                raise RuntimeError("Dimension manifest changed")

            audit["stage"] = "publication"

            manifest = {

                "pipeline_version":
                    config["pipeline_version"],

                "source_month": month,

                "source_manifest_sha256": source_hash,

                "dimension_version":
                    dimension_manifest["dimension_version"],

                "dimension_manifest_sha256":
                    dimension_manifest_hash,

                "metrics": {
                    "fact": fact_metrics,
                    "marts": mart_metrics,
                    "dimensions":
                        dimension_manifest["metrics"]
                },

                "published_at_utc": utc_now(),

                "files": parquet_inventory(staging)
            }

            write_manifest(
                staging / "_manifest.json",
                manifest
            )

            destination.parent.mkdir(
                parents=True,
                exist_ok=True
            )

            if destination.exists():
                raise FileExistsError(destination)

            staging.rename(destination)

        audit["status"] = "SUCCESS"
        audit["publication_status"] = "PUBLISHED"
        audit["metrics"] = manifest["metrics"]

        return manifest, "PUBLISHED"

    except (Exception, KeyboardInterrupt) as error:

        audit["status"] = "FAILED"
        audit["error_type"] = type(error).__name__
        audit["error"] = str(error)

        raise

    finally:

        audit["finished_at_utc"] = utc_now()

        audit["duration_seconds"] = round(
            time.perf_counter() - started,
            2
        )

        audit_path = audit_dir / f"{run_id}.json"

        try:

            write_manifest(audit_path, audit)

            print("Audit saved:", audit_path)

        finally:

            if spark is not None:
                spark.stop()


def main():

    parser = argparse.ArgumentParser(
        description="Execute incremental Gold processing"
    )

    parser.add_argument(
        "--month",
        required=True
    )

    args = parser.parse_args()

    manifest, status = run_gold(args.month)

    print("=" * 60)
    print("Source month:", args.month)
    print("Publication status:", status)
    print("Dimension version:",
          manifest["dimension_version"])

    print(json.dumps(
        manifest["metrics"],
        indent=4
    ))

    print("GOLD PIPELINE: PASSED")
    print("=" * 60)


if __name__ == "__main__":
    main()
