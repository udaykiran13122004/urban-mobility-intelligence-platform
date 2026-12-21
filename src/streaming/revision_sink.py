import json
import uuid
import shutil

from datetime import datetime, timezone


def bind_output(output, checkpoint, policy):

    metadata = json.loads(
        (checkpoint / "metadata").read_text()
    )

    binding = {
        "query_id": metadata["id"],
        "policy": policy,
        "checkpoint": str(checkpoint)
    }

    path = output / "_binding.json"

    if output.exists():

        if not path.is_file():
            raise RuntimeError("Missing revision sink binding")

        if json.loads(path.read_text()) != binding:
            raise RuntimeError("Revision sink binding mismatch")

    else:

        output.mkdir(parents=True, exist_ok=False)

        temporary = output / f".binding-{uuid.uuid4().hex}"

        temporary.write_text(
            json.dumps(binding, indent=4),
            encoding="utf-8"
        )

        temporary.replace(path)

    return binding


def verify_revision(batch, destination, binding, batch_id, count):

    manifest = json.loads(
        (destination / "_manifest.json").read_text()
    )

    if (
        manifest["batch_id"] != batch_id
        or manifest["query_id"] != binding["query_id"]
        or manifest["records"] != count
    ):
        raise RuntimeError("Revision metadata mismatch")

    published = batch.sparkSession.read.parquet(
        str(destination)
    ).select(*batch.columns)

    if (
        batch.exceptAll(published).count() != 0
        or published.exceptAll(batch).count() != 0
    ):
        raise RuntimeError("Revision content mismatch")


def publish_revision(
    batch,
    batch_id,
    output,
    checkpoint,
    policy,
    compression
):

    binding = bind_output(output, checkpoint, policy)

    destination = output / f"batch_id={batch_id}"

    staging = output / f".stage-{uuid.uuid4().hex}"

    batch.persist()

    try:

        count = batch.count()

        unique_keys = batch.select(
            "station_id",
            "window_start_utc"
        ).distinct().count()

        if count != unique_keys:
            raise RuntimeError("Duplicate revision keys")

        if destination.exists():

            verify_revision(
                batch, destination, binding, batch_id, count
            )

            print(f"Batch {batch_id}: SKIPPED ({count} rows)")

            return

        batch.write.mode("errorifexists").parquet(
            str(staging),
            compression=compression
        )

        manifest = {
            "batch_id": batch_id,
            "query_id": binding["query_id"],
            "records": count,
            "published_at_utc": datetime.now(
                timezone.utc
            ).isoformat()
        }

        (staging / "_manifest.json").write_text(
            json.dumps(manifest, indent=4),
            encoding="utf-8"
        )

        staging.rename(destination)

        print(f"Batch {batch_id}: PUBLISHED ({count} rows)")

    finally:

        batch.unpersist()

        if staging.exists():
            shutil.rmtree(staging)
