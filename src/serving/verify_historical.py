import argparse
import hashlib
import json

from psycopg import sql

from src.serving.gold_source import read_gold_source
from src.serving.postgres_client import get_connection


KEYS = {
    "dim_date": ("date_key",),
    "dim_station": ("station_key",),
    "dim_bike_type": ("bike_type_key",),
    "dim_membership": ("membership_key",),
    "mart_daily_demand": ("date_key",),
    "mart_hourly_demand": ("date_key", "trip_hour"),
    "mart_bike_type_demand": ("bike_type_key",),
    "mart_membership_demand": ("membership_key",),
    "mart_route_performance": (
        "start_station_key", "end_station_key"
    ),
    "mart_station_performance": ("station_key",)
}


def fingerprint_table(cursor, table, scope, value):

    target = sql.Identifier("analytics", table)

    query = sql.SQL("""
        COPY (
            SELECT *
            FROM {}
            WHERE {} = {}
            ORDER BY {}
        ) TO STDOUT
    """).format(
        target,
        sql.Identifier(scope),
        sql.Literal(value),
        sql.SQL(", ").join(
            sql.Identifier(key)
            for key in KEYS[table]
        )
    )

    digest = hashlib.sha256()

    with cursor.copy(query) as stream:
        while block := stream.read():
            digest.update(block)

    return digest.hexdigest()


def verify_historical(month):

    source = read_gold_source(month)

    version = source["dimension_version"]

    with get_connection("reader") as connection:

        connection.execute(
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
        )

        with connection.cursor() as cursor:

            publication = cursor.execute("""
                SELECT dimension_version,
                       manifest_sha256,
                       source_trip_count,
                       loaded_at_utc
                FROM analytics.historical_publications
                WHERE source_month = %s
            """, (month,)).fetchone()

            expected = (
                version,
                source["publication_sha256"],
                source["source_trip_count"]
            )

            if publication is None or publication[:3] != expected:
                raise RuntimeError("Publication metadata mismatch")

            result = {
                "source_month": month,
                "dimension_version": version,
                "publication_sha256": publication[1],
                "source_trip_count": publication[2],
                "loaded_at_utc": publication[3].isoformat(),
                "tables": {}
            }

            scopes = [
                ("dimension_version", version,
                 source["dimension_counts"]),
                ("source_month", month,
                 source["mart_counts"])
            ]

            for scope, value, tables in scopes:

                for table, expected_rows in tables.items():

                    query = sql.SQL("""
                        SELECT COUNT(*) FROM {}
                        WHERE {} = %s
                    """).format(
                        sql.Identifier("analytics", table),
                        sql.Identifier(scope)
                    )

                    count = cursor.execute(
                        query, (value,)
                    ).fetchone()[0]

                    if count != expected_rows:
                        raise RuntimeError(
                            f"Count mismatch: {table}"
                        )

                    result["tables"][table] = {
                        "records": count,
                        "sha256": fingerprint_table(
                            cursor, table, scope, value
                        )
                    }

    return result


if __name__ == "__main__":

    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True)
    args = parser.parse_args()

    print(json.dumps(
        verify_historical(args.month),
        indent=4,
        sort_keys=True
    ))
