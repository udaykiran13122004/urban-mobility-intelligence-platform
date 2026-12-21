import json
import os
import uuid

from datetime import datetime, timezone
from pathlib import Path

from src.settings import load_config, get_data_root

from src.streaming.snapshot_store import (
    load_snapshot,
    write_synced
)

from src.streaming.event_identity import (
    resolve_events,
    canonical_hash
)

from src.streaming.kafka_client import (
    get_topic_name,
    publish_json_batch
)


def build_batches(messages):

    batches = []
    batch = []
    total_bytes = 0

    for key, event in messages:

        size = len(key.encode("utf-8")) + len(
            json.dumps(
                event,
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":")
            ).encode("utf-8")
        )

        if size > 512 * 1024:
            raise ValueError(
                "Event exceeds Kafka event size limit"
            )

        if batch and (
            len(batch) >= 500
            or total_bytes + size > 8 * 1024 * 1024
        ):

            batches.append(batch)

            batch = []
            total_bytes = 0

        batch.append((key, event))
        total_bytes += size

    if batch:
        batches.append(batch)

    return batches


def validate_receipt(receipt, expected):

    for field in [
        "snapshot_sha256",
        "feed_name",
        "snapshot_identity",
        "metrics"
    ]:

        if receipt[field] != expected[field]:
            raise RuntimeError(
                f"Publication receipt mismatch: {field}"
            )

    if receipt["status"] != "PUBLISHED":
        raise RuntimeError(
            "Invalid publication receipt status"
        )

    if receipt["format_version"] != "1.0":
        raise RuntimeError(
            "Unknown publication receipt version"
        )

    if set(receipt["topics"]) != set(expected["topics"]):
        raise RuntimeError(
            "Publication topic inventory mismatch"
        )

    for logical_name, topic in expected["topics"].items():

        saved = receipt["topics"][logical_name]

        for field in [
            "topic_name",
            "event_count",
            "event_ids_sha256"
        ]:

            if saved[field] != topic[field]:
                raise RuntimeError(
                    f"Publication topic mismatch: {logical_name}"
                )

        offsets = [
            (partition, offset)
            for partition, values
            in saved["partition_offsets"].items()
            for offset in values
        ]

        if (
            len(offsets) != topic["event_count"]
            or len(offsets) != len(set(offsets))
        ):
            raise RuntimeError(
                "Publication offset reconciliation failed"
            )


def publish_snapshot(directory):

    directory = Path(directory)

    snapshot = load_snapshot(directory)

    manifest = json.loads(
        (directory / "_manifest.json").read_text()
    )

    feed_name = manifest["feed_name"]

    if feed_name not in {
        "station_information",
        "station_status"
    }:
        raise ValueError(
            "Unsupported publication feed"
        )

    result = resolve_events(snapshot, feed_name)

    groups = {
        feed_name: [
            (event["station_id"], event)
            for event in result["accepted"]
        ],
        "dead_letter": [
            (event["event_id"], event)
            for event in result["dead_letters"]
        ]
    }

    expected = {
        "format_version": "1.0",
        "snapshot_sha256": snapshot.sha256,
        "snapshot_identity": directory.name,
        "feed_name": feed_name,
        "metrics": result["metrics"],
        "topics": {}
    }

    for logical_name, messages in groups.items():

        event_ids = sorted([
            event["event_id"]
            for key, event in messages
        ])

        expected["topics"][logical_name] = {
            "topic_name": get_topic_name(logical_name),
            "event_count": len(messages),
            "event_ids_sha256": canonical_hash(event_ids)
        }

    receipt_dir = (
        get_data_root()
        / load_config()["storage"]["audit"]
        / "gbfs"
        / "publications"
        / f"feed={feed_name}"
    )

    receipt_dir.mkdir(
        parents=True, exist_ok=True
    )

    receipt_path = (
        receipt_dir
        / f"{directory.name}.json"
    )

    if receipt_path.exists():

        receipt = json.loads(
            receipt_path.read_text()
        )

        validate_receipt(receipt, expected)

        return {
            "status": "SKIPPED",
            "receipt_path": str(receipt_path),
            "receipt": receipt
        }

    # Validate and prepare every message before publishing.
    prepared = {
        logical_name: build_batches(messages)
        for logical_name, messages in groups.items()
    }

    publication_id = uuid.uuid4().hex

    started_at = datetime.now(
        timezone.utc
    ).isoformat()

    for logical_name, batches in prepared.items():

        partition_offsets = {}

        for batch in batches:

            deliveries = publish_json_batch(
                logical_name,
                batch,
                timeout=60
            )

            if len(deliveries) != len(batch):
                raise RuntimeError(
                    "Incomplete Kafka delivery confirmation"
                )

            for delivery in deliveries:

                if delivery["topic"] != (
                    expected["topics"][logical_name]
                    ["topic_name"]
                ):
                    raise RuntimeError(
                        "Unexpected Kafka delivery topic"
                    )

                partition = str(
                    delivery["partition"]
                )

                partition_offsets.setdefault(
                    partition, []
                ).append(delivery["offset"])

        expected["topics"][logical_name][
            "partition_offsets"
        ] = {
            partition: sorted(offsets)
            for partition, offsets
            in partition_offsets.items()
        }

    receipt = {
        **expected,
        "publication_id": publication_id,
        "status": "PUBLISHED",
        "started_at_utc": started_at,
        "completed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "archive_directory": str(directory)
    }

    validate_receipt(receipt, expected)

    temporary = receipt_dir / (
        f".{uuid.uuid4().hex}.tmp"
    )

    try:

        write_synced(
            temporary,
            json.dumps(
                receipt,
                indent=2,
                allow_nan=False
            ).encode("utf-8")
        )

        os.replace(temporary, receipt_path)

    finally:

        if temporary.exists():
            temporary.unlink()

    return {
        "status": "PUBLISHED",
        "receipt_path": str(receipt_path),
        "receipt": receipt
    }
