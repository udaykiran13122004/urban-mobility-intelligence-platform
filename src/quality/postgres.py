from src.serving.gold_source import read_gold_source
from src.serving.verify_historical import verify_historical
from src.serving.historical_loader import reconcile_historical
from src.serving.postgres_client import get_connection


def collect_postgres_historical(month):

    source = read_gold_source(month)

    verified = verify_historical(month)

    expected_tables = {
        **source["dimension_counts"],
        **source["mart_counts"]
    }

    actual_tables = {
        name: details["records"]
        for name, details in verified["tables"].items()
    }

    with get_connection("reader") as connection:

        connection.execute(
            "SET TRANSACTION ISOLATION LEVEL "
            "REPEATABLE READ, READ ONLY"
        )

        with connection.cursor() as cursor:

            reconcile_historical(cursor, source)

    expected_names = set(expected_tables)
    actual_names = set(actual_tables)

    metrics = {
        "postgres_trip_difference": abs(
            verified["source_trip_count"]
            - source["source_trip_count"]
        ),
        "postgres_table_set_difference": len(
            expected_names ^ actual_names
        ),
        "postgres_table_row_difference": sum(
            abs(expected_tables[name] - actual_tables[name])
            for name in expected_names & actual_names
        ),
        "postgres_mart_reconciliation": 1,
        "postgres_lineage_mismatch": int(
            verified["dimension_version"] != source["dimension_version"]
            or verified["publication_sha256"] != source["publication_sha256"]
        )
    }

    return {
        "source_month": month,
        "verified_publication": verified,
        "metrics": metrics
    }
