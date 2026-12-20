import json

from datetime import datetime, timezone

from pyspark.sql import functions as F

from src.settings import load_config, get_data_root


def normalize_station_id(column):
    """Normalize station IDs without numeric conversion."""

    value = F.trim(column.cast("string"))

    return F.when(
        F.length(value) > 0,
        value
    )


def make_station_key(column):
    """Generate a stable station dimension key."""

    config = load_config()["gold"]

    station_id = normalize_station_id(column)

    return F.when(
        station_id.isNull(),
        F.lit(config["unknown_station_key"])
    ).otherwise(
        F.sha2(
            F.concat(
                F.lit(config["station_namespace"] + ":"),
                station_id
            ),
            256
        )
    )


def read_gbfs_stations(spark):
    """Load the available GBFS station metadata snapshot."""

    config = load_config()

    path = (
        get_data_root()
        / config["storage"]["raw_gbfs"]
        / "station_information.json"
    )

    payload = json.loads(
        path.read_text(encoding="utf-8")
    )

    if payload["version"] != config["gbfs"]["expected_version"]:
        raise ValueError("Unexpected GBFS version")

    snapshot_time = datetime.fromtimestamp(
        payload["last_updated"],
        timezone.utc
    ).isoformat()

    rows = []
    short_codes = set()
    uuids = set()

    for station in payload["data"]["stations"]:

        uuid = str(station["station_id"]).strip()

        if not uuid or uuid in uuids:
            raise ValueError(
                f"Missing or duplicate GBFS UUID: {uuid}"
            )

        uuids.add(uuid)

        short_code = str(
            station.get("short_name") or ""
        ).strip()

        if not short_code:
            continue

        if short_code in short_codes:
            raise ValueError(
                f"Duplicate GBFS short code: {short_code}"
            )

        short_codes.add(short_code)

        rows.append((
            short_code,
            uuid,
            station.get("name"),
            float(station["lat"]),
            float(station["lon"]),
            station.get("capacity"),
            snapshot_time
        ))

    if not rows:
        raise ValueError("No usable GBFS station mappings")

    schema = """
        station_id string,
        gbfs_station_uuid string,
        gbfs_station_name string,
        gbfs_latitude double,
        gbfs_longitude double,
        gbfs_capacity integer,
        gbfs_snapshot_at_utc string
    """

    return spark.createDataFrame(rows, schema)


def summarize_station_observations(trips):
    """Aggregate historical start and end station observations."""

    def endpoint(prefix, timestamp_column):

        return F.struct(
            normalize_station_id(
                F.col(f"{prefix}_station_id")
            ).alias("station_id"),

            normalize_station_id(
                F.col(f"{prefix}_station_name")
            ).alias("station_name"),

            F.col(f"{prefix}_lat").alias("latitude"),

            F.col(f"{prefix}_lng").alias("longitude"),

            F.col(timestamp_column).alias("observed_at")
        )

    observations = trips.select(
        F.explode(
            F.array(
                endpoint("start", "started_at_local"),
                endpoint("end", "ended_at_local")
            )
        ).alias("endpoint")
    ).select("endpoint.*")

    coordinates_valid = (
        F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
        & ~F.isnan("latitude")
        & ~F.isnan("longitude")
    )

    return observations.groupBy("station_id").agg(

        F.count("*").alias("endpoint_observations"),

        F.min("observed_at").alias("first_observed_local"),

        F.max("observed_at").alias("last_observed_local"),

        F.max(
            F.when(
                F.col("station_name").isNotNull(),

                F.struct(
                    "observed_at",
                    "station_name"
                )
            )
        ).alias("_latest_name"),

        F.max(
            F.when(
                coordinates_valid,

                F.struct(
                    "observed_at",
                    "latitude",
                    "longitude"
                )
            )
        ).alias("_latest_coordinates")
    )


def build_station_dimension(spark, monthly_trips, gbfs):
    """Build one dimension row per historical station identity."""

    monthly_trips = list(monthly_trips)

    if not monthly_trips:
        raise ValueError("At least one Silver partition is required")

    summaries = [
        summarize_station_observations(trips)
        for trips in monthly_trips
    ]

    combined = summaries[0]

    for summary in summaries[1:]:
        combined = combined.unionByName(summary)

    # Guarantee that an unknown station exists even when
    # all historical station identifiers are populated.
    seed = spark.range(1).select(*[
        (
            F.lit(0).cast(field.dataType)
            if field.name == "endpoint_observations"
            else F.lit(None).cast(field.dataType)
        ).alias(field.name)
        for field in combined.schema.fields
    ])

    combined = combined.unionByName(seed)

    historical = combined.groupBy("station_id").agg(

        F.sum(
            "endpoint_observations"
        ).alias("endpoint_observations"),

        F.min(
            "first_observed_local"
        ).alias("first_observed_local"),

        F.max(
            "last_observed_local"
        ).alias("last_observed_local"),

        F.max("_latest_name").alias("_latest_name"),

        F.max(
            "_latest_coordinates"
        ).alias("_latest_coordinates")
    )

    known = F.col("station_id").isNotNull()

    historical = historical.select(

        make_station_key(
            F.col("station_id")
        ).alias("station_key"),

        F.col("station_id"),

        F.when(
            known,
            F.col("_latest_name.station_name")
        ).otherwise(
            F.lit("Unknown station")
        ).alias("station_name"),

        F.when(
            known,
            F.col("_latest_coordinates.latitude")
        ).alias("historical_latitude"),

        F.when(
            known,
            F.col("_latest_coordinates.longitude")
        ).alias("historical_longitude"),

        F.when(
            known,
            F.col("first_observed_local")
        ).alias("first_observed_local"),

        F.when(
            known,
            F.col("last_observed_local")
        ).alias("last_observed_local"),

        F.col("endpoint_observations")
    )

    dimension = historical.join(
        F.broadcast(gbfs),
        on="station_id",
        how="left"
    )

    dimension = dimension.withColumn(
        "gbfs_match_status",

        F.when(
            F.col("station_id").isNull(),
            "UNKNOWN"
        ).when(
            F.col("gbfs_station_uuid").isNotNull(),
            "MATCHED"
        ).otherwise("UNMATCHED")
    )

    return dimension.select(
        "station_key",
        "station_id",
        "station_name",
        "historical_latitude",
        "historical_longitude",
        "first_observed_local",
        "last_observed_local",
        "endpoint_observations",
        "gbfs_station_uuid",
        "gbfs_station_name",
        "gbfs_latitude",
        "gbfs_longitude",
        "gbfs_capacity",
        "gbfs_snapshot_at_utc",
        "gbfs_match_status"
    )
