from datetime import datetime, timedelta, timezone

from psycopg import sql
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType


UTC_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def get_table_columns(cursor, schema, table):

    cursor.execute("""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        ORDER BY ordinal_position
    """, (schema, table))

    columns = tuple(
        row[0] for row in cursor.fetchall()
    )

    if not columns:
        raise ValueError(
            f"Table not found: {schema}.{table}"
        )

    return columns


def configure_copy_session(spark):

    spark.conf.set(
        "spark.sql.files.maxPartitionBytes",
        16 * 1024 * 1024
    )


def prepare_dataframe(frame, columns):

    columns = tuple(columns)

    if len(columns) != len(set(columns)):
        raise ValueError("Duplicate target columns")

    if len(frame.columns) != len(set(frame.columns)):
        raise ValueError("Duplicate source columns")

    missing = set(columns) - set(frame.columns)
    extra = set(frame.columns) - set(columns)

    if missing or extra:
        raise ValueError(
            f"Column mismatch: missing={missing}, extra={extra}"
        )

    selected = frame.select(*columns)

    utc_indexes = []

    expressions = []

    for index, field in enumerate(selected.schema.fields):

        if isinstance(field.dataType, TimestampType):

            expressions.append(
                F.unix_micros(F.col(field.name))
                .alias(field.name)
            )

            utc_indexes.append(index)

        else:
            expressions.append(F.col(field.name))

    return selected.select(*expressions), utc_indexes


def convert_row(row, utc_indexes):

    values = list(row)

    for index in utc_indexes:

        if values[index] is not None:

            values[index] = UTC_EPOCH + timedelta(
                microseconds=values[index]
            )

    return tuple(values)


def copy_dataframe(
    cursor,
    relation,
    columns,
    frame,
    expected_rows
):
    """Transfer Spark rows within the caller's transaction."""

    if type(expected_rows) is not int or expected_rows < 0:
        raise ValueError("Invalid expected row count")

    columns = tuple(columns)

    prepared, utc_indexes = prepare_dataframe(
        frame, columns
    )

    command = sql.SQL(
        "COPY {} ({}) FROM STDIN"
    ).format(
        sql.Identifier(*relation),
        sql.SQL(", ").join(
            sql.Identifier(column)
            for column in columns
        )
    )

    count = 0

    with cursor.copy(command) as writer:

        for row in prepared.toLocalIterator(
            prefetchPartitions=False
        ):

            if count >= expected_rows:
                raise RuntimeError(
                    "Source exceeds expected record count"
                )

            writer.write_row(
                convert_row(row, utc_indexes)
            )

            count += 1

            if count % 100000 == 0:
                print(
                    f"{'.'.join(relation)}: "
                    f"{count:,} records transferred",
                    flush=True
                )

        if count != expected_rows:
            raise RuntimeError(
                f"Expected {expected_rows}, received {count}"
            )

    print(
        f"{'.'.join(relation)}: "
        f"{count:,} records copied",
        flush=True
    )

    return count
