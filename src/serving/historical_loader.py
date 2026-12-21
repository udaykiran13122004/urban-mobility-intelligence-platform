from psycopg import sql
from pyspark.sql import functions as F

from src.serving.bulk_copy import (
    get_table_columns,
    copy_dataframe
)


def scoped_count(cursor, target, scope, value):

    statement = sql.SQL(
        "SELECT COUNT(*) FROM {} WHERE {} = %s"
    ).format(
        target,
        sql.Identifier(scope)
    )

    return cursor.execute(
        statement, (value,)
    ).fetchone()[0]


def publish_table(
    cursor, table, frame, scope,
    value, expected_rows, replay
):

    target = sql.Identifier("analytics", table)

    columns = get_table_columns(
        cursor, "analytics", table
    )

    existing = scoped_count(
        cursor, target, scope, value
    )

    if not replay:

        if existing != 0:
            raise RuntimeError(
                f"Unexpected existing records: {table}"
            )

        count = copy_dataframe(
            cursor,
            ("analytics", table),
            columns,
            frame,
            expected_rows
        )

        if scoped_count(
            cursor, target, scope, value
        ) != expected_rows:
            raise RuntimeError(
                f"Published count mismatch: {table}"
            )

        return count

    if existing != expected_rows:
        raise RuntimeError(
            f"Replay count mismatch: {table}"
        )

    stage_name = f"stage_{table}"
    stage = sql.Identifier("pg_temp", stage_name)

    cursor.execute(
        sql.SQL(
            "CREATE TEMP TABLE {} (LIKE {}) ON COMMIT DROP"
        ).format(
            sql.Identifier(stage_name),
            target
        )
    )

    copy_dataframe(
        cursor,
        ("pg_temp", stage_name),
        columns,
        frame,
        expected_rows
    )

    projection = sql.SQL(", ").join(
        sql.Identifier(column)
        for column in columns
    )

    comparison = sql.SQL("""
        SELECT EXISTS (
            SELECT {columns} FROM {stage}
            EXCEPT ALL
            SELECT {columns} FROM {target}
            WHERE {scope} = %s
        )
    """).format(
        columns=projection,
        stage=stage,
        target=target,
        scope=sql.Identifier(scope)
    )

    mismatch = cursor.execute(
        comparison, (value,)
    ).fetchone()[0]

    if mismatch:
        raise RuntimeError(
            f"Replay data mismatch: {table}"
        )

    cursor.execute(
        sql.SQL("DROP TABLE {}").format(stage)
    )

    print(f"{table}: VERIFIED, SKIPPED", flush=True)

    return 0


def publish_dimensions(spark, cursor, source):

    version = source["dimension_version"]

    checksum = source["dimension_manifest_sha256"]

    existing = cursor.execute("""
        SELECT manifest_sha256
        FROM analytics.dimension_versions
        WHERE dimension_version = %s
    """, (version,)).fetchone()

    replay = existing is not None

    if replay:

        if existing[0] != checksum:
            raise RuntimeError(
                "Existing dimension manifest mismatch"
            )

    else:

        cursor.execute("""
            INSERT INTO analytics.dimension_versions
                (dimension_version, manifest_sha256)
            VALUES (%s, %s)
        """, (version, checksum))

    loaded = 0

    for table, expected in source["dimension_counts"].items():

        path = source["dimension_path"] / table

        frame = spark.read.parquet(str(path))

        frame = frame.withColumn(
            "dimension_version", F.lit(version)
        )

        loaded += publish_table(
            cursor, table, frame,
            "dimension_version", version,
            expected, replay
        )

    return loaded


def publish_historical(spark, cursor, source):

    cursor.execute(
        "SELECT pg_advisory_xact_lock(710043::bigint)"
    )

    month = source["source_month"]
    version = source["dimension_version"]
    checksum = source["publication_sha256"]
    trips = source["source_trip_count"]

    existing = cursor.execute("""
        SELECT dimension_version,
               manifest_sha256,
               source_trip_count
        FROM analytics.historical_publications
        WHERE source_month = %s
    """, (month,)).fetchone()

    replay = existing is not None

    if replay and existing != (version, checksum, trips):
        raise RuntimeError(
            "Existing historical publication mismatch"
        )

    dimension_rows = publish_dimensions(
        spark, cursor, source
    )

    if not replay:

        cursor.execute("""
            INSERT INTO analytics.historical_publications
                (source_month, dimension_version,
                 manifest_sha256, source_trip_count)
            VALUES (%s, %s, %s, %s)
        """, (month, version, checksum, trips))

    mart_rows = 0

    for table, expected in source["mart_counts"].items():

        path = source["publication_path"] / "marts" / table

        frame = spark.read.parquet(str(path))

        frame = frame.withColumn(
            "dimension_version", F.lit(version)
        )

        mart_rows += publish_table(
            cursor, table, frame,
            "source_month", month,
            expected, replay
        )

    return {
        "status": "SKIPPED" if replay else "SUCCESS",
        "dimension_rows": dimension_rows,
        "mart_rows": mart_rows,
        "loaded_rows": dimension_rows + mart_rows
    }


def reconcile_historical(cursor, source):

    month = source["source_month"]
    expected_trips = source["source_trip_count"]

    for table in source["mart_counts"]:

        target = sql.Identifier("analytics", table)

        if table == "mart_station_performance":

            query = sql.SQL("""
                SELECT COALESCE(SUM(departure_count), 0),
                       COALESCE(SUM(arrival_count), 0),
                       COALESCE(SUM(net_inflow), 0)
                FROM {}
                WHERE source_month = %s
            """).format(target)

            actual = cursor.execute(
                query, (month,)
            ).fetchone()

            if actual != (expected_trips, expected_trips, 0):
                raise RuntimeError(
                    "Station flow reconciliation failed"
                )

        else:

            query = sql.SQL("""
                SELECT COALESCE(SUM(trip_count), 0)
                FROM {}
                WHERE source_month = %s
            """).format(target)

            actual = cursor.execute(
                query, (month,)
            ).fetchone()[0]

            if actual != expected_trips:
                raise RuntimeError(
                    f"Trip reconciliation failed: {table}"
                )

        print(f"{table}: RECONCILED", flush=True)
