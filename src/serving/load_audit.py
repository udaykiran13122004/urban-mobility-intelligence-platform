from uuid import uuid4

from psycopg.types.json import Jsonb

from src.serving.postgres_client import get_connection


def start_audit(pipeline, month=None):

    run_id = uuid4()

    with get_connection("loader") as connection:

        connection.execute("""
            INSERT INTO ops.load_audit
                (run_id, pipeline, source_month, status)
            VALUES (%s, %s, %s, 'RUNNING')
        """, (run_id, pipeline, month))

    return run_id


def finish_audit(
    cursor, run_id, status,
    expected_rows, loaded_rows,
    checksum, details
):

    cursor.execute("""
        UPDATE ops.load_audit
        SET status = %s,
            completed_at_utc = clock_timestamp(),
            expected_rows = %s,
            loaded_rows = %s,
            source_manifest_sha256 = %s,
            details = %s
        WHERE run_id = %s AND status = 'RUNNING'
    """, (
        status, expected_rows, loaded_rows,
        checksum, Jsonb(details), run_id
    ))

    if cursor.rowcount != 1:
        raise RuntimeError("Audit completion failed")


def fail_audit(run_id, error):

    with get_connection("loader") as connection:

        connection.execute("""
            UPDATE ops.load_audit
            SET status = 'FAILED',
                completed_at_utc = clock_timestamp(),
                loaded_rows = 0,
                error_type = %s,
                error_message = %s
            WHERE run_id = %s AND status = 'RUNNING'
        """, (
            type(error).__name__,
            "Load failed; see execution output",
            run_id
        ))
