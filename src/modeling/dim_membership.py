from pyspark.sql import functions as F


MEMBERSHIP_KEYS = {
    "unknown": 0,
    "member": 1,
    "casual": 2
}


def build_membership_dimension(spark):
    """Build the membership dimension."""

    rows = [
        (key, category)
        for category, key in MEMBERSHIP_KEYS.items()
    ]

    return spark.createDataFrame(
        rows,
        "membership_key int, member_casual string"
    )


def make_membership_key(column):
    """Map membership categories to stable integer keys."""

    mapping = F.create_map(*[
        expression
        for category, key in MEMBERSHIP_KEYS.items()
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
