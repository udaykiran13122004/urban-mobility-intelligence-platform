from pyspark.sql import functions as F


BIKE_TYPE_KEYS = {
    "unknown": 0,
    "classic_bike": 1,
    "electric_bike": 2,
    "docked_bike": 3
}


def build_bike_type_dimension(spark):
    """Build the bicycle type dimension."""

    rows = [
        (key, category)
        for category, key in BIKE_TYPE_KEYS.items()
    ]

    return spark.createDataFrame(
        rows,
        "bike_type_key int, rideable_type string"
    )


def make_bike_type_key(column):
    """Map a bicycle category to a stable integer key."""

    mapping = F.create_map(*[
        expression
        for category, key in BIKE_TYPE_KEYS.items()
        for expression in (
            F.lit(category),
            F.lit(key)
        )
    ])

    normalized = F.lower(
        F.trim(column.cast("string"))
    )

    return F.coalesce(
        F.element_at(mapping, normalized),
        F.lit(0)
    ).cast("int")
