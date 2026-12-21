import re

from pathlib import Path
from uuid import UUID

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root

from src.modeling.gold_storage import (
    fingerprint,
    parquet_inventory
)

from src.streaming.availability_mart import (
    read_latest_availability
)

from src.serving.gold_source import (
    read_manifest_with_hash,
    require,
    record_count
)


def read_availability_source(spark):

    config = load_config()["spark_streaming"]

    output = (
        get_data_root()
        / config["availability_mart_directory"]
    )

    binding, binding_hash = read_manifest_with_hash(
        output / "_binding.json"
    )

    query_id = str(UUID(binding["query_id"]))

    policy = binding["policy"]

    require(
        policy["version"] == "availability-v1",
        "Unexpected availability policy"
    )

    require(
        policy["window"] == "5 minutes",
        "Unexpected availability window"
    )

    checkpoint = Path(binding["checkpoint"])

    metadata, _ = read_manifest_with_hash(
        checkpoint / "metadata"
    )

    require(
        str(UUID(metadata["id"])) == query_id,
        "Checkpoint identity mismatch"
    )

    revisions = {}

    inventory = []

    for path in sorted(output.glob("batch_id=*")):

        require(
            path.is_dir()
            and re.fullmatch(r"batch_id=(0|[1-9][0-9]*)", path.name),
            f"Invalid revision directory: {path}"
        )

        batch_id = int(path.name.split("=")[1])

        manifest, checksum = read_manifest_with_hash(
            path / "_manifest.json"
        )

        require(
            manifest["batch_id"] == batch_id,
            "Revision batch ID mismatch"
        )

        require(
            str(UUID(manifest["query_id"])) == query_id,
            "Revision query identity mismatch"
        )

        revisions[batch_id] = record_count(
            manifest["records"]
        )

        inventory.append({
            "batch_id": batch_id,
            "manifest_sha256": checksum,
            "files": parquet_inventory(path)
        })

    require(bool(revisions), "No published revisions")

    visible = {
        path.name
        for path in output.iterdir()
        if not path.name.startswith((".", "_"))
    }

    require(
        visible == {
            f"batch_id={batch_id}"
            for batch_id in revisions
        },
        "Unexpected availability output contents"
    )

    committed = [
        int(path.name)
        for path in (checkpoint / "commits").iterdir()
        if path.is_file() and path.name.isdigit()
    ]

    require(
        max(committed, default=-1) >= max(revisions),
        "Latest published revision is not checkpoint committed"
    )

    raw = spark.read.parquet(str(output))

    observed = {
        row["batch_id"]: row["count"]
        for row in raw.groupBy("batch_id").count().collect()
    }

    require(
        set(observed).issubset(revisions),
        "Unregistered revision records"
    )

    for batch_id, expected in revisions.items():

        require(
            observed.get(batch_id, 0) == expected,
            f"Revision record count mismatch: {batch_id}"
        )

    invalid_keys = raw.filter(
        F.col("station_id").isNull()
        | (F.length(F.trim("station_id")) == 0)
        | F.col("window_start_utc").isNull()
    ).limit(1).count()

    require(invalid_keys == 0, "Invalid revision keys")

    duplicates = (
        raw.groupBy(
            "batch_id",
            "station_id",
            "window_start_utc"
        )
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    require(duplicates == 0, "Duplicate revision keys")

    latest = read_latest_availability(spark, output)

    expected_rows = raw.select(
        "station_id", "window_start_utc"
    ).distinct().count()

    require(
        latest.count() == expected_rows,
        "Latest availability count mismatch"
    )

    source = {
        "query_id": query_id,
        "policy_sha256": fingerprint(policy),
        "revision_count": len(revisions),
        "latest_batch_id": max(revisions),
        "expected_rows": expected_rows,
        "source_sha256": fingerprint({
            "binding_sha256": binding_hash,
            "revisions": inventory
        })
    }

    return latest, source
