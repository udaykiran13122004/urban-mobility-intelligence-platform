import json
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import TopicPartition

from src.settings import load_config, get_data_root

from src.streaming.kafka_client import (
    get_consumer,
    get_topic_name
)

from src.streaming.snapshot_store import (
    load_snapshot,
    write_synced
)

from src.streaming.event_identity import (
    resolve_events,
    canonical_hash,
    make_event_id,
    make_dead_letter_id
)

from src.streaming.publish_gbfs import validate_receipt


def verify_publication(receipt_path):

    receipt_path = Path(receipt_path)

    receipt = json.loads(
        receipt_path.read_text()
    )

    feed_name = receipt["feed_name"]

    snapshot = load_snapshot(
        receipt["archive_directory"]
    )

    resolved = resolve_events(
        snapshot, feed_name
    )

    groups = {
        feed_name: resolved["accepted"],
        "dead_letter": resolved["dead_letters"]
    }

    expected = {
        "snapshot_sha256": snapshot.sha256,
        "snapshot_identity": Path(
            receipt["archive_directory"]
        ).name,
        "feed_name": feed_name,
        "metrics": resolved["metrics"],
        "topics": {}
    }

    for logical_name, events in groups.items():

        expected["topics"][logical_name] = {
            "topic_name": get_topic_name(logical_name),
            "event_count": len(events),
            "event_ids_sha256": canonical_hash(
                sorted([
                    event["event_id"]
                    for event in events
                ])
            )
        }

    validate_receipt(receipt, expected)

    consumer = get_consumer(
        group_id=f"gbfs-verification-{uuid.uuid4().hex}"
    )

    report = {
        "publication_id": receipt["publication_id"],
        "receipt_path": str(receipt_path),
        "feed_name": feed_name,
        "topics": {}
    }

    try:

        for logical_name, events in groups.items():

            topic = receipt["topics"][logical_name]

            topic_name = topic["topic_name"]

            expected_events = {
                event["event_id"]: event
                for event in events
            }

            if len(expected_events) != len(events):
                raise RuntimeError(
                    "Duplicate expected event identities"
                )

            received = set()

            partition_metrics = {}

            for partition, offsets in (
                topic["partition_offsets"].items()
            ):

                partition = int(partition)

                offsets = sorted(offsets)

                if not offsets:
                    continue

                low, high = consumer.get_watermark_offsets(
                    TopicPartition(topic_name, partition),
                    timeout=10
                )

                if offsets[0] < low or offsets[-1] >= high:
                    raise RuntimeError(
                        "Expected Kafka offsets unavailable"
                    )

                consumer.assign([
                    TopicPartition(
                        topic_name,
                        partition,
                        offsets[0]
                    )
                ])

                position = 0

                deadline = time.monotonic() + 60

                while position < len(offsets):

                    remaining = (
                        deadline - time.monotonic()
                    )

                    if remaining <= 0:
                        raise TimeoutError(
                            "Kafka verification timed out"
                        )

                    message = consumer.poll(
                        min(1.0, remaining)
                    )

                    if message is None:
                        continue

                    if message.error():
                        raise RuntimeError(
                            str(message.error())
                        )

                    if (
                        message.topic() != topic_name
                        or message.partition() != partition
                    ):
                        raise RuntimeError(
                            "Unexpected Kafka partition"
                        )

                    offset = message.offset()

                    target = offsets[position]

                    if offset < target:
                        continue

                    if offset > target:
                        raise RuntimeError(
                            f"Expected offset missing: {target}"
                        )

                    event = json.loads(
                        message.value()
                    )

                    event_id = event["event_id"]

                    if event_id in received:
                        raise RuntimeError(
                            "Duplicate received event ID"
                        )

                    if event_id not in expected_events:
                        raise RuntimeError(
                            "Unexpected Kafka event ID"
                        )

                    if logical_name == "dead_letter":

                        calculated_id = make_dead_letter_id(
                            event
                        )

                        expected_key = event_id

                    else:

                        calculated_id = make_event_id(
                            event
                        )

                        expected_key = event["station_id"]

                    if calculated_id != event_id:
                        raise RuntimeError(
                            "Event identity verification failed"
                        )

                    if message.key() != (
                        expected_key.encode("utf-8")
                    ):
                        raise RuntimeError(
                            "Kafka message key mismatch"
                        )

                    if canonical_hash(event) != canonical_hash(
                        expected_events[event_id]
                    ):
                        raise RuntimeError(
                            "Kafka event payload mismatch"
                        )

                    received.add(event_id)

                    position += 1

                partition_metrics[str(partition)] = {
                    "verified_records": position,
                    "first_offset": offsets[0],
                    "last_offset": offsets[-1],
                    "low_watermark": low,
                    "high_watermark": high
                }

                print(
                    "Partition:", partition,
                    "| Verified:", position,
                    "| Low watermark:", low,
                    "| High watermark:", high
                )

            if received != set(expected_events):
                raise RuntimeError(
                    "Published event reconciliation failed"
                )

            if canonical_hash(sorted(received)) != (
                topic["event_ids_sha256"]
            ):
                raise RuntimeError(
                    "Event inventory checksum mismatch"
                )

            report["topics"][logical_name] = {
                "topic_name": topic_name,
                "expected_records": len(expected_events),
                "verified_records": len(received),
                "record_count_difference": 0,
                "partitions": partition_metrics,
                "status": "SUCCESS"
            }

            print(
                "Topic:", topic_name,
                "| Verified records:", len(received)
            )

    finally:

        consumer.close()

    report["status"] = "SUCCESS"

    return report


def main():

    audit_root = (
        get_data_root()
        / load_config()["storage"]["audit"]
        / "gbfs"
    )

    reports = []

    for name in [
        "station_information",
        "station_status"
    ]:

        files = sorted(
            (
                audit_root
                / "publications"
                / f"feed={name}"
            ).glob("snapshot=*.json")
        )

        if not files:
            raise FileNotFoundError(
                f"No publication receipt for {name}"
            )

        print("=" * 60)
        print("Verifying feed:", name)

        reports.append(
            verify_publication(files[-1])
        )

    total = sum(
        topic["verified_records"]
        for report in reports
        for topic in report["topics"].values()
    )

    run_id = uuid.uuid4().hex

    audit = {
        "run_id": run_id,
        "verified_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": "SUCCESS",
        "total_verified_events": total,
        "reports": reports
    }

    destination = (
        audit_root / "verification"
        / f"{run_id}.json"
    )

    destination.parent.mkdir(
        parents=True, exist_ok=True
    )

    write_synced(
        destination,
        json.dumps(
            audit,
            indent=4
        ).encode("utf-8")
    )

    print("=" * 60)
    print("Total verified Kafka events:", total)
    print("Message key validation: PASSED")
    print("Event ID validation: PASSED")
    print("Payload integrity: PASSED")
    print("Offset reconciliation: PASSED")
    print("Source-to-Kafka reconciliation: PASSED")
    print("Verification audit:", destination)
    print("GBFS KAFKA VERIFICATION: PASSED")
    print("=" * 60)


if __name__ == "__main__":
    main()
