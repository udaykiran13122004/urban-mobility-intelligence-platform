import json
from pathlib import Path

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root
from src.ingestion.download_trips import validate_month
from src.processing.schemas import BRONZE_TRIP_SCHEMA


def get_bronze_inventory(month):
    """Return the validated monthly Bronze file inventory."""

    validate_month(month)

    config = load_config()

    partition = (
        get_data_root()
        / config["storage"]["bronze_trips"]
        / f"source_month={month}"
    )

    manifest_path = partition / "_manifest.json"

    with manifest_path.open(encoding="utf-8") as file:
        manifest = json.load(file)

    if manifest["source_month"] != month:
        raise ValueError("Manifest source month mismatch")

    paths = []
    filenames = set()

    for entry in manifest["files"]:
        filename = entry["filename"]

        if (
            Path(filename).name != filename
            or not filename.endswith(".csv")
            or filename in filenames
        ):
            raise ValueError(f"Invalid manifest file: {filename}")

        path = partition / filename

        if not path.is_file():
            raise FileNotFoundError(path)

        if path.stat().st_size != entry["size_bytes"]:
            raise ValueError(f"File size mismatch: {filename}")

        filenames.add(filename)
        paths.append(str(path))

    if not paths:
        raise ValueError("No Bronze CSV files found")

    actual_files = {
        path.name for path in partition.glob("*.csv")
    }

    if actual_files != filenames:
        raise ValueError("Bronze partition inventory mismatch")

    expected_rows = sum(
        entry["rows"] for entry in manifest["files"]
    )

    if expected_rows != manifest["total_rows"]:
        raise ValueError("Manifest row count mismatch")

    return paths, expected_rows


def read_bronze_trips(spark, month):
    """Load one monthly Bronze partition using an explicit schema."""

    paths, expected_rows = get_bronze_inventory(month)

    df = (
        spark.read
        .schema(BRONZE_TRIP_SCHEMA)
        .option("header", "true")
        .option("enforceSchema", "false")
        .option("mode", "FAILFAST")
        .option("encoding", "UTF-8")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(paths)
        .withColumn("source_month", F.lit(month))
        .withColumn(
            "source_file",
            F.regexp_extract(
                F.input_file_name(),
                r"([^/]+)$",
                1
            )
        )
    )

    return df, expected_rows
