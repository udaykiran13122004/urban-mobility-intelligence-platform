from src.modeling.read_silver import read_silver_trips
from src.modeling.reconcile_gold import reconcile_ride_ids
from src.serving.gold_source import read_gold_source


def collect_historical_metrics(spark, month):

    source = read_gold_source(month)

    silver, manifest = read_silver_trips(
        spark, month
    )

    gold = spark.read.parquet(
        str(
            source["publication_path"]
            / "facts"
            / "fact_trips"
        )
    )

    silver_count = silver.count()
    gold_count = gold.count()

    identities = reconcile_ride_ids(
        [silver], [gold]
    )

    metrics = {
        "accepted_trips": silver_count,
        "gold_fact_records": gold_count,
        "duplicate_ride_ids": identities["duplicate_silver_ids"],
        "duplicate_gold_ride_ids": identities["duplicate_gold_ids"],
        "missing_gold_ids": identities["missing_gold_ids"],
        "unexpected_gold_ids": identities["unexpected_gold_ids"],
        "month_mismatch_ids": identities["month_mismatch_ids"],
        "invalid_id_groups": identities["invalid_id_groups"],
        "missing_source_months": identities["missing_source_months"],
        "fact_reconciliation_difference": abs(
            silver_count - gold_count
        ),
        "silver_manifest_difference": abs(
            silver_count - manifest["accepted_records"]
        ),
        "gold_manifest_difference": abs(
            gold_count - source["source_trip_count"]
        )
    }

    return {
        "source_month": month,
        "dimension_version": source["dimension_version"],
        "publication_sha256": source["publication_sha256"],
        "metrics": metrics,
        "identity_reconciliation": identities
    }
