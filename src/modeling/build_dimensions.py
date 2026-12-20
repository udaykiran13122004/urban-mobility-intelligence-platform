import argparse
import json
import tempfile

from calendar import monthrange
from datetime import datetime, timezone
from pathlib import Path

from src.settings import load_config, get_data_root
from src.ingestion.download_trips import validate_month

from src.processing.spark_session import get_spark_session
from src.modeling.read_silver import read_silver_trips

from src.modeling.dim_date import build_date_dimension

from src.modeling.dim_station import (
    build_station_dimension,
    read_gbfs_stations
)

from src.modeling.dim_bike_type import (
    build_bike_type_dimension
)

from src.modeling.dim_membership import (
    build_membership_dimension
)

from src.modeling.gold_storage import (
    sha256_file,
    fingerprint,
    parquet_inventory,
    verify_inventory,
    require_disk_space,
    write_manifest,
    read_manifest
)


DIMENSION_KEYS = {
    "dim_date": "date_key",
    "dim_station": "station_key",
    "dim_bike_type": "bike_type_key",
    "dim_membership": "membership_key"
}


def configured_months_through(month):

    validate_month(month)

    config = load_config()["historical"]

    months = sorted(set([
        config["baseline_month"],
        config["incremental_month"],
        *config.get("additional_months", [])
    ]))

    for period in months:
        validate_month(period)

    if month not in months:
        raise ValueError("Source month is not configured")

    return [
        period for period in months
        if period <= month
    ]


def dimension_inputs(months):

    config = load_config()

    root = get_data_root()

    silver = root / config["storage"]["silver_trips"]

    gbfs = (
        root
        / config["storage"]["raw_gbfs"]
        / "station_information.json"
    )

    return {
        "pipeline_version":
            config["gold"]["pipeline_version"],

        "station_namespace":
            config["gold"]["station_namespace"],

        "unknown_station_key":
            config["gold"]["unknown_station_key"],

        "source_months": months,

        "silver_manifest_hashes": {
            month: sha256_file(
                silver
                / f"source_month={month}"
                / "_manifest.json"
            )
            for month in months
        },

        "gbfs_snapshot_sha256": sha256_file(gbfs)
    }


def load_dimensions(spark, directory):

    directory = Path(directory)

    return {
        name: spark.read.parquet(
            str(directory / name)
        )
        for name in DIMENSION_KEYS
    }


def validate_dimensions(dimensions, months, source_records):

    metrics = {}

    for name, key in DIMENSION_KEYS.items():

        rows = dimensions[name].collect()

        keys = [row[key] for row in rows]

        if None in keys or len(keys) != len(set(keys)):

            raise ValueError(
                f"Invalid dimension primary keys: {name}"
            )

        metrics[name] = len(rows)

    expected_dates = sum(
        monthrange(
            int(month[:4]),
            int(month[4:])
        )[1]
        for month in months
    )

    if metrics["dim_date"] != expected_dates:
        raise ValueError("Date dimension count mismatch")

    if metrics["dim_bike_type"] != 4:
        raise ValueError("Bicycle dimension count mismatch")

    if metrics["dim_membership"] != 3:
        raise ValueError("Membership dimension count mismatch")

    stations = dimensions["dim_station"].collect()

    unknown_key = load_config()["gold"]["unknown_station_key"]

    unknown = [
        row for row in stations
        if row["station_key"] == unknown_key
    ]

    if len(unknown) != 1 or unknown[0]["station_id"] is not None:
        raise ValueError("Invalid unknown station record")

    known = [
        row["station_id"]
        for row in stations
        if row["station_id"] is not None
    ]

    if len(known) != len(set(known)):
        raise ValueError("Duplicate station natural keys")

    endpoint_total = sum(
        row["endpoint_observations"]
        for row in stations
    )

    if endpoint_total != source_records * 2:
        raise ValueError("Station endpoint count mismatch")

    metrics["station_endpoint_observations"] = endpoint_total

    metrics["matched_stations"] = sum(
        row["gbfs_match_status"] == "MATCHED"
        for row in stations
    )

    metrics["unmatched_stations"] = sum(
        row["gbfs_match_status"] == "UNMATCHED"
        for row in stations
    )

    return metrics


def publish_dimensions(spark, months):

    months = sorted(set(months))

    if not months:
        raise ValueError("No source months supplied")

    config = load_config()["gold"]

    root = get_data_root()

    inputs = dimension_inputs(months)

    version = fingerprint(inputs)

    destination = (
        root
        / config["dimensions"]
        / f"version={version}"
    )

    if destination.exists():

        manifest = read_manifest(
            destination / "_manifest.json"
        )

        if (
            manifest["dimension_version"] != version
            or manifest["inputs"] != inputs
        ):
            raise ValueError("Dimension fingerprint mismatch")

        verify_inventory(
            destination,
            manifest["files"]
        )

        return destination, manifest, "SKIPPED"

    require_disk_space()

    work_dir = root / config["work_dir"]

    work_dir.mkdir(parents=True, exist_ok=True)

    trips = []
    source_records = 0

    for month in months:

        df, manifest = read_silver_trips(
            spark, month
        )

        trips.append(df)

        source_records += manifest["accepted_records"]

    dimensions = {

        "dim_date":
            build_date_dimension(spark, months),

        "dim_station":
            build_station_dimension(
                spark,
                trips,
                read_gbfs_stations(spark)
            ),

        "dim_bike_type":
            build_bike_type_dimension(spark),

        "dim_membership":
            build_membership_dimension(spark)
    }

    with tempfile.TemporaryDirectory(
        dir=work_dir,
        prefix="dimensions-"
    ) as temporary:

        staging = Path(temporary) / "dimension_set"

        staging.mkdir()

        for name, df in dimensions.items():

            print("Writing dimension:", name)

            df.coalesce(1).write.mode(
                "errorifexists"
            ).parquet(
                str(staging / name),
                compression=config["compression"]
            )

        persisted = load_dimensions(
            spark, staging
        )

        metrics = validate_dimensions(
            persisted,
            months,
            source_records
        )

        if dimension_inputs(months) != inputs:

            raise RuntimeError(
                "Dimension source inputs changed during processing"
            )

        manifest = {

            "dimension_version": version,

            "inputs": inputs,

            "source_records": source_records,

            "metrics": metrics,

            "files": parquet_inventory(staging),

            "published_at_utc": datetime.now(
                timezone.utc
            ).isoformat()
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

    return destination, manifest, "PUBLISHED"


def main():

    parser = argparse.ArgumentParser(
        description="Publish versioned Gold dimensions"
    )

    parser.add_argument(
        "--through-month",
        required=True
    )

    args = parser.parse_args()

    months = configured_months_through(
        args.through_month
    )

    spark = get_spark_session(
        "GoldDimensionPublication"
    )

    try:

        path, manifest, status = publish_dimensions(
            spark, months
        )

        print("=" * 60)
        print("Publication status:", status)
        print("Dimension version:",
              manifest["dimension_version"])
        print("Source records:",
              manifest["source_records"])
        print(json.dumps(manifest["metrics"], indent=4))
        print("Destination:", path)
        print("DIMENSION PUBLICATION: PASSED")
        print("=" * 60)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
