import argparse
import json
import re
import shutil

from pathlib import Path

from src.processing.spark_session import get_spark_session
from src.modeling.gold_storage import require_disk_space

from src.serving.gold_source import read_gold_source
from src.serving.bulk_copy import configure_copy_session
from src.serving.postgres_client import get_connection

from src.serving.historical_loader import (
    publish_historical,
    reconcile_historical
)

from src.serving.load_audit import (
    start_audit,
    finish_audit,
    fail_audit
)


def check_disk_space():

    require_disk_space()

    windows_drive = Path("/mnt/c")

    if windows_drive.exists():

        free = shutil.disk_usage(windows_drive).free

        if free < 5 * 1024 ** 3:
            raise RuntimeError(
                "Insufficient C drive free space"
            )


def run_historical(month):

    if not re.fullmatch(
        r"[0-9]{4}(0[1-9]|1[0-2])", month
    ):
        raise ValueError("Invalid source month")

    run_id = start_audit("historical", month)

    spark = None

    try:

        check_disk_space()

        source = read_gold_source(month)

        expected = (
            sum(source["dimension_counts"].values())
            + sum(source["mart_counts"].values())
        )

        spark = get_spark_session("PostgresHistoricalLoad")

        configure_copy_session(spark)

        with get_connection("loader") as connection:

            with connection.cursor() as cursor:

                result = publish_historical(
                    spark, cursor, source
                )

                reconcile_historical(cursor, source)

                result["expected_rows"] = expected
                result["verified_rows"] = expected
                result["source_month"] = month
                result["source_trip_count"] = (
                    source["source_trip_count"]
                )

                finish_audit(
                    cursor, run_id, result["status"],
                    expected, result["loaded_rows"],
                    source["publication_sha256"],
                    result
                )

    except (Exception, KeyboardInterrupt) as error:

        try:
            fail_audit(run_id, error)
        except Exception:
            print("WARNING: Failure audit could not be saved")

        raise

    finally:

        if spark is not None:
            spark.stop()

    print("=" * 60)
    print("Run ID:", run_id)
    print(json.dumps(result, indent=4))
    print("POSTGRESQL HISTORICAL LOAD: PASSED")
    print("=" * 60)

    return result


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--month", required=True
    )

    args = parser.parse_args()

    run_historical(args.month)


if __name__ == "__main__":
    main()
