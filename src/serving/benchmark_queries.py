import hashlib
import json

from statistics import median

from src.settings import load_config
from src.serving.postgres_client import get_connection


TOP_ROUTES = """
    SELECT start_station_key,
           end_station_key,
           start_station_name,
           end_station_name,
           trip_count
    FROM analytics.v_route_performance
    WHERE source_month = %s
      AND route_status = 'KNOWN_STATIONS'
    ORDER BY trip_count DESC,
             start_station_key, end_station_key
    LIMIT 20
"""


INBOUND_ROUTES = """
    SELECT start_station_key,
           end_station_key,
           start_station_name,
           end_station_name,
           trip_count
    FROM analytics.v_route_performance
    WHERE source_month = %s
      AND end_station_key = %s
    ORDER BY trip_count DESC, start_station_key
    LIMIT 20
"""


def walk_plan(plan):

    yield plan

    for child in plan.get("Plans", []):
        yield from walk_plan(child)


def benchmark(cursor, query, parameters):

    rows = cursor.execute(
        query, parameters
    ).fetchall()

    checksum = hashlib.sha256(
        json.dumps(rows, default=str).encode("utf-8")
    ).hexdigest()

    samples = []

    for _ in range(3):

        response = cursor.execute(
            "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
            + query,
            parameters
        ).fetchone()[0][0]

        samples.append(response["Execution Time"])

    plan = response["Plan"]

    nodes = list(walk_plan(plan))

    return {
        "records": len(rows),
        "result_sha256": checksum,
        "execution_samples_ms": samples,
        "median_execution_ms": median(samples),
        "plan_nodes": [
            node["Node Type"] for node in nodes
        ],
        "indexes": sorted({
            node["Index Name"]
            for node in nodes
            if "Index Name" in node
        }),
        "shared_hit_blocks": plan.get("Shared Hit Blocks", 0),
        "shared_read_blocks": plan.get("Shared Read Blocks", 0),
        "temp_read_blocks": plan.get("Temp Read Blocks", 0),
        "temp_written_blocks": plan.get("Temp Written Blocks", 0)
    }


def run_benchmarks():

    month = load_config()["historical"]["incremental_month"]

    with get_connection("reader") as connection:

        with connection.cursor() as cursor:

            station = cursor.execute("""
                SELECT station_key
                FROM analytics.mart_station_performance
                WHERE source_month = %s
                  AND station_key <> 'UNKNOWN'
                ORDER BY arrival_count DESC, station_key
                LIMIT 1
            """, (month,)).fetchone()[0]

            size = cursor.execute("""
                SELECT pg_database_size(current_database())
            """).fetchone()[0]

            return {
                "source_month": month,
                "destination_station_key": station,
                "database_size_bytes": size,
                "queries": {
                    "top_routes": benchmark(
                        cursor, TOP_ROUTES, (month,)
                    ),
                    "inbound_routes": benchmark(
                        cursor, INBOUND_ROUTES,
                        (month, station)
                    )
                }
            }


if __name__ == "__main__":
    print(json.dumps(run_benchmarks(), indent=4))
