import fcntl
import json
import uuid

from datetime import datetime, timezone

from src.settings import load_config, get_data_root
from src.processing.spark_session import get_spark_session


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def run_file_pipeline(
    name,
    output,
    checkpoint,
    build_dataframe,
    partition_columns,
    batch_writer=None
):
    """Execute a checkpointed file-to-file streaming pipeline."""

    config = load_config()["spark_streaming"]

    audit_dir = get_data_root() / config["audit_directory"]

    audit_dir.mkdir(parents=True, exist_ok=True)

    run_id = uuid.uuid4().hex

    audit_path = audit_dir / f"{name}-{run_id}.json"

    audit = {
        "run_id": run_id,
        "pipeline": name,
        "started_at_utc": utc_now(),
        "status": "RUNNING",
        "output_path": str(output),
        "checkpoint_path": str(checkpoint),
        "batches": []
    }

    spark = None
    query = None

    with (audit_dir / f".{name}.lock").open("a") as lock:

        try:

            fcntl.flock(
                lock,
                fcntl.LOCK_EX | fcntl.LOCK_NB
            )

            if output.exists() != checkpoint.exists():
                raise RuntimeError(
                    "Output/checkpoint mismatch"
                )

            if output.exists():

                marker = (
                    "_binding.json"
                    if batch_writer is not None
                    else "_spark_metadata"
                )

                if not (output / marker).exists():
                    raise RuntimeError(
                        "Missing output metadata"
                    )

                if not (checkpoint / "metadata").is_file():
                    raise RuntimeError(
                        "Missing checkpoint metadata"
                    )

            spark = get_spark_session(name)

            spark.conf.set(
                "spark.sql.adaptive.enabled",
                "false"
            )

            df = build_dataframe(spark)

            if not df.isStreaming:
                raise ValueError(
                    "A streaming DataFrame is required"
                )

            writer = (
                df.writeStream
                .queryName(name)
                .format("parquet")
                .outputMode("update" if batch_writer is not None else "append")
                .option(
                    "compression",
                    config["compression"]
                )
                .option(
                    "checkpointLocation",
                    str(checkpoint)
                )
                .trigger(availableNow=True)
            )

            if partition_columns:
                writer = writer.partitionBy(
                    *partition_columns
                )

            if batch_writer is not None:

                if partition_columns:
                    raise ValueError(
                        "Custom batch writer manages partitioning"
                    )

                query = writer.foreachBatch(
                    batch_writer
                ).start()

            else:

                query = writer.start(str(output))

            audit["query_id"] = query.id
            audit["query_run_id"] = query.runId

            if not query.awaitTermination(600):
                raise TimeoutError(
                    f"{name} execution timed out"
                )

            if query.exception() is not None:
                raise RuntimeError(str(query.exception()))

            progress = {}

            for item in query.recentProgress:

                progress[item["batchId"]] = {
                    "batch_id": item["batchId"],
                    "input_records": item["numInputRows"],
                    "event_time": item.get("eventTime", {}),
                    "state_operators": [
                        dict(operator)
                        for operator in item.get(
                            "stateOperators", []
                        )
                    ]
                }

            audit["batches"] = [
                progress[key]
                for key in sorted(progress)
            ]

            audit["reported_input_records"] = sum(
                batch["input_records"]
                for batch in audit["batches"]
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
                    print(json.dumps(
                        audit, indent=4, default=str
                    ))
                    print("Audit saved:", audit_path)
                    print("=" * 60)

    return audit
