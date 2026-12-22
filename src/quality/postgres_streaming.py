from psycopg import sql

from src.serving.postgres_client import get_connection

from src.serving.availability_source import (
    read_availability_source
)

from src.serving.bulk_copy import (
    get_table_columns,
    prepare_dataframe,
    convert_row
)


def ordered_rows(rows):

    previous = None

    for row in rows:

        row = tuple(row)

        key = row[:2]

        if None in key:
            raise ValueError("Missing availability key")

        if previous is not None and key <= previous:
            raise ValueError("Duplicate or unordered key")

        previous = key

        yield row


def compare_ordered_rows(expected, actual):

    expected = iter(ordered_rows(expected))
    actual = iter(ordered_rows(actual))

    left = next(expected, None)
    right = next(actual, None)

    matching = missing = unexpected = mismatched = 0

    while left is not None or right is not None:

        if right is None or (
            left is not None and left[:2] < right[:2]
        ):
            missing += 1
            left = next(expected, None)

        elif left is None or right[:2] < left[:2]:

            unexpected += 1
            right = next(actual, None)

        else:

            if left == right:
                matching += 1
            else:
                mismatched += 1

            left = next(expected, None)
            right = next(actual, None)

    return {
        "matching_postgres_rows": matching,
        "missing_postgres_rows": missing,
        "unexpected_postgres_rows": unexpected,
        "mismatched_postgres_rows": mismatched
    }


def collect_postgres_streaming(spark):

    latest, source = read_availability_source(spark)

    keys = (
        "station_id",
        "window_start_utc"
    )

    columns = keys + tuple(
        sorted(set(latest.columns) - set(keys))
    )

    prepared, utc_indexes = prepare_dataframe(
        latest, columns
    )

    prepared = prepared.orderBy(*keys)

    expected = (
        convert_row(row, utc_indexes)
        for row in prepared.toLocalIterator(
            prefetchPartitions=False
        )
    )

    with get_connection("reader") as connection:

        connection.execute(
            "SET TRANSACTION ISOLATION LEVEL "
            "REPEATABLE READ, READ ONLY"
        )

        connection.execute(
            "SET LOCAL TIME ZONE 'UTC'"
        )

        with connection.cursor() as cursor:

            database_columns = get_table_columns(
                cursor,
                "streaming",
                "station_availability"
            )

            if set(database_columns) != (
                set(columns) | {"source_query_id"}
            ):
                raise RuntimeError(
                    "Availability serving schema mismatch"
                )

            binding = cursor.execute("""
                SELECT query_id::text, policy_sha256
                FROM streaming.availability_source
                WHERE source_name = 'station_availability'
            """).fetchone()

            source_mismatch = int(
                binding != (
                    str(source["query_id"]),
                    source["policy_sha256"]
                )
            )

            query_mismatch = cursor.execute("""
                SELECT COUNT(*)
                FROM streaming.station_availability
                WHERE source_query_id IS DISTINCT FROM %s::uuid
            """, (
                str(source["query_id"]),
            )).fetchone()[0]

        query = sql.SQL("""
            SELECT {}
            FROM streaming.station_availability
            ORDER BY station_id COLLATE "C",
                     window_start_utc
        """).format(
            sql.SQL(", ").join(
                sql.Identifier(column)
                for column in columns
            )
        )

        with connection.cursor(
            name="quality_availability"
        ) as cursor:

            cursor.itersize = 1000

            cursor.execute(query)

            metrics = compare_ordered_rows(
                expected, cursor
            )

    metrics["postgres_streaming_source_mismatch"] = (
        source_mismatch
    )

    metrics["postgres_streaming_query_mismatch_rows"] = (
        query_mismatch
    )

    return {
        "source": source,
        "metrics": metrics
    }
