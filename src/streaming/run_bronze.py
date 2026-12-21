import fcntl
import json
import uuid

from datetime import datetime, timezone

from src.settings import load_config, get_data_root
from src.streaming.streaming_session import get_streaming_session
from src.streaming.kafka_source import read_kafka_stream


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def run_bronze():
    """Persist raw Kafka records using a durable file sink."""

    config = load_config()["spark_streaming"]
    root = get_data_root()

    output = root / config["bronze_directory"]

    checkpoint = root / config["checkpoint_directory"]

    audit_dir = root / config["audit_directory"]

    audit_dir.mkdir(parents=True, exist_ok=True)

    run_id = uuid.uuid4().hex

    audit = {
        "run_id": run_id,
        "pipeline": "gbfs-streaming-bronze",
        "started_at_utc": utc_now(),
        "status": "RUNNING",
        "output_path": str(output),
        "checkpoint_path": str(checkpoint),
        "batches": []
    }

    audit_path = audit_dir / f"{run_id}.json"

    spark = None
    query = None

    with (audit_dir / ".bronze.lock").open("a") as lock:

        try:

            fcntl.flock(
                lock,
                fcntl.LOCK_EX | fcntl.LOCK_NB
            )

            # Preserve the relationship between sink and checkpoint.
            if output.exists() != checkpoint.exists():
                raise RuntimeError(
                    "Output/checkpoint mismatch; "
                    "manual inspection required"
                )

            if output.exists():

                if not (
                    output / "_spark_metadata"
                ).is_dir():
                    raise RuntimeError(
                        "Missing file sink metadata"
                    )

                if not (
                    checkpoint / "metadata"
                ).is_file():
                    raise RuntimeError(
                        "Missing checkpoint metadata"
                    )

            spark = get_streaming_session(
                "GBFSStreamingBronzeIngestion"
            )

            source = read_kafka_stream(spark)

            query = (
                source.writeStream
                .queryName("gbfs_bronze_ingestion")
                .format("parquet")
                .outputMode("append")
                .partitionBy("topic")
                .option(
                    "compression",
                    config["compression"]
                )
                .option(
                    "checkpointLocation",
                    str(checkpoint)
                )
                .trigger(availableNow=True)
                .start(str(output))
            )

            audit["query_id"] = query.id

            audit["query_run_id"] = query.runId

            if not query.awaitTermination(600):
                raise TimeoutError(
                    "Bronze streaming execution timed out"
                )

            if query.exception() is not None:
                raise RuntimeError(str(query.exception()))

            progress = {
                item["batchId"]: item["numInputRows"]
                for item in query.recentProgress
            }

            audit["batches"] = [
                {
                    "batch_id": batch_id,
                    "input_records": records
                }
                for batch_id, records in sorted(progress.items())
            ]

            audit["reported_input_records"] = sum(
                progress.values()
            )

            audit["status"] = "SUCCESS"

        except KeyboardInterrupt:

            audit["status"] = "INTERRUPTED"

            raise

        except Exception as error:

            audit["status"] = "FAILED"
            audit["error_type"] = type(error).__name__
            audit["error_message"] = str(error)

            raise

        finally:

            try:

                if query is not None and query.isActive:
                    query.stop()

            finally:

                try:

                    if spark is not None:
                        spark.stop()

                finally:

                    audit["completed_at_utc"] = utc_now()

                    temporary = audit_path.with_suffix(".tmp")

                    temporary.write_text(
                        json.dumps(
                            audit,
                            indent=4,
                            default=str
                        ),
                        encoding="utf-8"
                    )

                    temporary.replace(audit_path)

                    print("=" * 60)
                    print(json.dumps(audit, indent=4,
                                     default=str))
                    print("Audit saved:", audit_path)
                    print("=" * 60)

    print("STREAMING BRONZE INGESTION: PASSED")

    return audit


if __name__ == "__main__":
    run_bronze()
