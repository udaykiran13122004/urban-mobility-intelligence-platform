import json

from src.processing.spark_session import get_spark_session

from src.serving.postgres_client import get_connection
from src.serving.bulk_copy import configure_copy_session
from src.serving.run_historical import check_disk_space

from src.serving.availability_source import (
    read_availability_source
)

from src.serving.availability_loader import (
    publish_availability
)

from src.serving.load_audit import (
    start_audit,
    finish_audit,
    fail_audit
)


def run_availability():

    run_id = start_audit("streaming_availability")

    spark = None

    try:

        check_disk_space()

        spark = get_spark_session("PostgresAvailabilityLoad")

        configure_copy_session(spark)

        frame, source = read_availability_source(spark)

        with get_connection("loader") as connection:

            with connection.cursor() as cursor:

                result = publish_availability(
                    cursor, frame, source
                )

                result.update(source)

                finish_audit(
                    cursor,
                    run_id,
                    result["status"],
                    source["expected_rows"],
                    result["loaded_rows"],
                    source["source_sha256"],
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
    print("POSTGRESQL AVAILABILITY LOAD: PASSED")
    print("=" * 60)

    return result


if __name__ == "__main__":
    run_availability()
