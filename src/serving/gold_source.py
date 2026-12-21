import hashlib
import json
import re

from src.settings import load_config, get_data_root
from src.modeling.gold_storage import verify_inventory


DIMENSIONS = (
    "dim_date",
    "dim_station",
    "dim_bike_type",
    "dim_membership"
)

MARTS = (
    "mart_daily_demand",
    "mart_hourly_demand",
    "mart_bike_type_demand",
    "mart_membership_demand",
    "mart_route_performance",
    "mart_station_performance"
)


def read_manifest_with_hash(path):

    payload = path.read_bytes()

    manifest = json.loads(payload)

    if not isinstance(manifest, dict):
        raise ValueError(f"Invalid manifest: {path}")

    return manifest, hashlib.sha256(payload).hexdigest()


def require(condition, message):

    if not condition:
        raise ValueError(message)


def record_count(value):

    require(
        type(value) is int and value >= 0,
        f"Invalid record count: {value}"
    )

    return value


def read_gold_source(month):
    """Validate a historical Gold publication before serving."""

    require(
        isinstance(month, str)
        and re.fullmatch(r"[0-9]{4}(0[1-9]|1[0-2])", month),
        "Invalid source month"
    )

    config = load_config()
    root = get_data_root()

    gold = root / config["storage"]["gold"]

    publication = (
        gold / "publications" / f"source_month={month}"
    )

    manifest, publication_hash = read_manifest_with_hash(
        publication / "_manifest.json"
    )

    require(
        manifest["source_month"] == month,
        "Gold source month mismatch"
    )

    require(
        manifest["pipeline_version"]
        == config["gold"]["pipeline_version"],
        "Unexpected Gold pipeline version"
    )

    version = manifest["dimension_version"]

    require(
        isinstance(version, str)
        and re.fullmatch(r"[0-9a-f]{64}", version),
        "Invalid dimension version"
    )

    dimensions = gold / "dimensions" / f"version={version}"

    dim_manifest, dimension_hash = read_manifest_with_hash(
        dimensions / "_manifest.json"
    )

    require(
        dim_manifest["dimension_version"] == version,
        "Dimension version mismatch"
    )

    require(
        manifest["dimension_manifest_sha256"] == dimension_hash,
        "Dimension manifest checksum mismatch"
    )

    require(
        month in dim_manifest["inputs"]["source_months"],
        "Dimension snapshot does not cover source month"
    )

    silver = (
        root / config["storage"]["silver_trips"]
        / f"source_month={month}"
    )

    silver_manifest, silver_hash = read_manifest_with_hash(
        silver / "_manifest.json"
    )

    require(
        manifest["source_manifest_sha256"] == silver_hash,
        "Silver manifest checksum mismatch"
    )

    require(
        silver_manifest["source_month"] == month,
        "Silver source month mismatch"
    )

    metrics = manifest["metrics"]

    trips = record_count(
        metrics["fact"]["total_records"]
    )

    require(
        trips == silver_manifest["accepted_records"],
        "Silver-to-Gold record count mismatch"
    )

    require(
        metrics["fact"]["status"] == "SUCCESS",
        "Gold fact validation unsuccessful"
    )

    require(
        metrics["fact"]["record_count_difference"] == 0,
        "Gold record reconciliation failed"
    )

    dimension_counts = {}

    for name in DIMENSIONS:

        count = record_count(
            dim_manifest["metrics"][name]
        )

        require(
            count == metrics["dimensions"][name],
            f"Dimension count mismatch: {name}"
        )

        dimension_counts[name] = count

    mart_counts = {}

    require(
        set(metrics["marts"]) == set(MARTS),
        "Unexpected historical marts"
    )

    for name in MARTS:

        mart = metrics["marts"][name]

        mart_counts[name] = record_count(mart["records"])

        if name == "mart_station_performance":

            require(
                mart["departures"] == trips
                and mart["arrivals"] == trips,
                "Station flow reconciliation failed"
            )

        else:

            require(
                mart["trip_count"] == trips,
                f"Mart trip reconciliation failed: {name}"
            )

    publication_files = verify_inventory(
        publication,
        manifest["files"]
    )

    dimension_files = verify_inventory(
        dimensions,
        dim_manifest["files"]
    )

    require(
        {
            item["filename"].split("/")[0]
            for item in dimension_files
        } == set(DIMENSIONS),
        "Unexpected dimension directories"
    )

    expected_marts = {
        f"marts/{name}" for name in MARTS
    }

    expected_marts.add("facts/fact_trips")

    require(
        {
            "/".join(item["filename"].split("/")[:2])
            for item in publication_files
        } == expected_marts,
        "Unexpected Gold publication directories"
    )

    return {
        "source_month": month,
        "dimension_version": version,
        "publication_path": publication,
        "dimension_path": dimensions,
        "publication_sha256": publication_hash,
        "dimension_manifest_sha256": dimension_hash,
        "source_trip_count": trips,
        "dimension_counts": dimension_counts,
        "mart_counts": mart_counts,
        "publication_file_count": len(publication_files),
        "dimension_file_count": len(dimension_files)
    }
