from uuid import UUID

from psycopg import sql
from pyspark.sql import functions as F

from src.serving.bulk_copy import (
    get_table_columns,
    copy_dataframe
)


def register_source(cursor, source):

    query_id = UUID(source["query_id"])

    policy = source["policy_sha256"]

    cursor.execute("""
        INSERT INTO streaming.availability_source
            (source_name, query_id, policy_sha256)
        VALUES ('station_availability', %s, %s)
        ON CONFLICT (source_name) DO NOTHING
    """, (query_id, policy))

    existing = cursor.execute("""
        SELECT query_id, policy_sha256
        FROM streaming.availability_source
        WHERE source_name = 'station_availability'
    """).fetchone()

    if existing != (query_id, policy):
        raise RuntimeError(
            "Streaming source identity or policy mismatch"
        )


def merge_availability(
    cursor,
    columns,
    target_relation=("streaming", "station_availability"),
    stage_relation=("pg_temp", "stage_availability")
):

    target = sql.Identifier(*target_relation)
    stage = sql.Identifier(*stage_relation)

    target_row = sql.SQL("ROW({})").format(
        sql.SQL(", ").join(
            sql.Identifier("t", name)
            for name in columns
        )
    )

    stage_row = sql.SQL("ROW({})").format(
        sql.SQL(", ").join(
            sql.Identifier("s", name)
            for name in columns
        )
    )

    validation = sql.SQL("""
        SELECT
            COUNT(*) FILTER (
                WHERE s.station_id IS NULL
            ),
            COUNT(*) FILTER (
                WHERE t.source_query_id <> s.source_query_id
            ),
            COUNT(*) FILTER (
                WHERE t.batch_id > s.batch_id
            ),
            COUNT(*) FILTER (
                WHERE t.batch_id = s.batch_id
                AND {target_row} IS DISTINCT FROM {stage_row}
            )
        FROM {target} t
        LEFT JOIN {stage} s
        USING (station_id, window_start_utc)
    """).format(
        target=target,
        stage=stage,
        target_row=target_row,
        stage_row=stage_row
    )

    missing, identity, stale, conflicts = cursor.execute(
        validation
    ).fetchone()

    if any((missing, identity, stale, conflicts)):
        raise RuntimeError(
            f"Invalid availability snapshot: "
            f"missing={missing}, identity={identity}, "
            f"stale={stale}, conflicts={conflicts}"
        )

    classification = sql.SQL("""
        SELECT
            COUNT(*) FILTER (
                WHERE t.station_id IS NULL
            ),
            COUNT(*) FILTER (
                WHERE t.batch_id < s.batch_id
            ),
            COUNT(*) FILTER (
                WHERE t.batch_id = s.batch_id
            )
        FROM {stage} s
        LEFT JOIN {target} t
        USING (station_id, window_start_utc)
    """).format(target=target, stage=stage)

    inserted, updated, unchanged = cursor.execute(
        classification
    ).fetchone()

    projection = sql.SQL(", ").join(
        sql.Identifier(name) for name in columns
    )

    assignments = sql.SQL(", ").join(
        sql.SQL("{} = EXCLUDED.{}").format(
            sql.Identifier(name),
            sql.Identifier(name)
        )
        for name in columns
        if name not in ("station_id", "window_start_utc")
    )

    statement = sql.SQL("""
        INSERT INTO {target} AS t ({columns})
        SELECT {columns} FROM {stage}
        WHERE TRUE
        ON CONFLICT (station_id, window_start_utc)
        DO UPDATE SET {assignments}
        WHERE t.batch_id < EXCLUDED.batch_id
          AND t.source_query_id = EXCLUDED.source_query_id
    """).format(
        target=target,
        stage=stage,
        columns=projection,
        assignments=assignments
    )

    cursor.execute(statement)

    changed = cursor.rowcount

    if changed != inserted + updated:
        raise RuntimeError("Upsert record count mismatch")

    expected = inserted + updated + unchanged

    count = cursor.execute(
        sql.SQL("SELECT COUNT(*) FROM {}").format(target)
    ).fetchone()[0]

    if count != expected:
        raise RuntimeError("Availability target count mismatch")

    comparison = sql.SQL("""
        SELECT EXISTS (
            SELECT {columns} FROM {stage}
            EXCEPT ALL
            SELECT {columns} FROM {target}
        )
    """).format(
        columns=projection,
        stage=stage,
        target=target
    )

    if cursor.execute(comparison).fetchone()[0]:
        raise RuntimeError("Availability data mismatch")

    return {
        "status": "SUCCESS" if changed else "SKIPPED",
        "inserted_rows": inserted,
        "updated_rows": updated,
        "unchanged_rows": unchanged,
        "loaded_rows": changed,
        "verified_rows": count
    }


def publish_availability(cursor, frame, source):

    cursor.execute(
        "SELECT pg_advisory_xact_lock(710043::bigint)"
    )

    register_source(cursor, source)

    frame = frame.withColumn(
        "source_query_id",
        F.lit(source["query_id"])
    )

    columns = get_table_columns(
        cursor, "streaming", "station_availability"
    )

    cursor.execute("""
        CREATE TEMP TABLE stage_availability (
            LIKE streaming.station_availability
            INCLUDING CONSTRAINTS
            INCLUDING INDEXES
        ) ON COMMIT DROP
    """)

    copy_dataframe(
        cursor,
        ("pg_temp", "stage_availability"),
        columns,
        frame,
        source["expected_rows"]
    )

    return merge_availability(cursor, columns)
