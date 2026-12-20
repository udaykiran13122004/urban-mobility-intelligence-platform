import logging

from pyspark.sql import functions as F
from pyspark.sql.window import Window


logger = logging.getLogger(__name__)


def resolve_duplicate_trips(classified):
    """Resolve duplicate IDs within one classified monthly partition."""

    accepted = classified.filter(
        F.col("quality_status") != "REJECTED"
    )

    rejected = classified.filter(
        F.col("quality_status") == "REJECTED"
    )

    duplicate_ids = (
        accepted.groupBy("ride_id")
        .count()
        .filter(F.col("count") > 1)
        .select("ride_id")
    )

    # Fast path: avoid a wide deduplication shuffle when no IDs repeat.
    if duplicate_ids.limit(1).count() == 0:
        logger.info("No duplicate accepted ride IDs found")
        return classified

    unique_trips = accepted.join(
        duplicate_ids,
        on="ride_id",
        how="left_anti"
    )

    duplicates = accepted.join(
        duplicate_ids,
        on="ride_id",
        how="inner"
    )

    partition_window = Window.partitionBy("ride_id")

    ordered_window = (
        Window.partitionBy("ride_id")
        .orderBy(F.col("source_file").asc_nulls_last())
    )

    duplicates = (
        duplicates.withColumn(
            "_payload",
            F.to_json(
                F.col("raw_record"),
                {"ignoreNullFields": "false"}
            )
        )
        .withColumn(
            "_minimum_payload",
            F.min("_payload").over(partition_window)
        )
        .withColumn(
            "_maximum_payload",
            F.max("_payload").over(partition_window)
        )
        .withColumn(
            "_duplicate_rank",
            F.row_number().over(ordered_window)
        )
    )

    conflicting = (
        F.col("_minimum_payload")
        != F.col("_maximum_payload")
    )

    duplicates = duplicates.withColumn(
        "_duplicate_reason",
        F.when(
            conflicting,
            "CONFLICTING_DUPLICATE_RIDE_ID"
        )
        .when(
            F.col("_duplicate_rank") > 1,
            "EXACT_DUPLICATE_RIDE_ID"
        )
    )

    duplicates = (
        duplicates.withColumn(
            "rejection_reasons",
            F.when(
                F.col("_duplicate_reason").isNotNull(),
                F.array_union(
                    F.col("rejection_reasons"),
                    F.array(F.col("_duplicate_reason"))
                )
            ).otherwise(F.col("rejection_reasons"))
        )
        .withColumn(
            "quality_status",
            F.when(
                F.col("_duplicate_reason").isNotNull(),
                "REJECTED"
            ).otherwise(F.col("quality_status"))
        )
        .drop(
            "_payload",
            "_minimum_payload",
            "_maximum_payload",
            "_duplicate_rank",
            "_duplicate_reason"
        )
    )

    return (
        rejected
        .unionByName(unique_trips)
        .unionByName(duplicates)
    )
