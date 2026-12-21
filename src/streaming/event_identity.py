import hashlib
import json

from collections import defaultdict

from src.streaming.gbfs_events import build_events


def canonical_hash(value):
    """Generate a deterministic SHA-256 identity."""

    payload = json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False
    ).encode("utf-8")

    return hashlib.sha256(payload).hexdigest()


def make_event_id(event):
    """Exclude transport and ingestion metadata."""

    identity = {
        "schema_version": event["schema_version"],
        "source_system": event["source_system"],
        "event_type": event["event_type"],
        "source_last_updated": (
            event["source_last_updated"]
        ),
        "station_id": event["station_id"],
        "quality_flags": sorted(
            event["quality_flags"]
        ),
        "data": event["data"]
    }

    return canonical_hash(identity)


def make_dead_letter_id(event):

    identity = {
        "schema_version": event["schema_version"],
        "source_system": event["source_system"],
        "event_type": "dead_letter",
        "original_event_type": (
            event["original_event_type"]
        ),
        "snapshot_sha256": event["snapshot_sha256"],
        "record_index": event["record_index"],
        "error_type": event["error_type"],
        "error_message": event["error_message"]
    }

    return canonical_hash(identity)


def resolve_events(snapshot, feed_name):

    accepted, rejected = build_events(
        snapshot, feed_name
    )

    groups = defaultdict(list)

    for event in accepted:

        identified = {
            **event,
            "event_id": make_event_id(event)
        }

        groups[event["station_id"]].append(
            identified
        )

    unique_events = []

    dead_letters = list(rejected)

    duplicate_count = 0
    conflicting_count = 0

    for station_id, events in groups.items():

        identities = {
            event["event_id"]
            for event in events
        }

        if len(identities) == 1:

            winner = min(
                events,
                key=lambda event: event["record_index"]
            )

            unique_events.append(winner)

            duplicate_count += len(events) - 1

        else:

            # Do not arbitrarily choose a conflicting record.
            for event in events:

                index = event["record_index"]

                dead_letter = {
                    key: value
                    for key, value in event.items()
                    if key not in {
                        "event_id",
                        "data",
                        "quality_flags"
                    }
                }

                dead_letter.update({
                    "event_type": "dead_letter",
                    "original_event_type": feed_name,
                    "error_type": "DuplicateStationError",
                    "error_message": (
                        "Conflicting station records "
                        "within one source snapshot"
                    ),
                    "raw_record": (
                        snapshot.document["data"]
                        ["stations"][index]
                    )
                })

                dead_letters.append(dead_letter)

                conflicting_count += 1

    for event in dead_letters:

        event["event_id"] = make_dead_letter_id(
            event
        )

    source_count = len(
        snapshot.document["data"]["stations"]
    )

    metrics = {
        "source_records": source_count,
        "accepted_records": len(unique_events),
        "validation_rejected_records": len(rejected),
        "conflicting_records": conflicting_count,
        "duplicate_records_suppressed": duplicate_count,
        "dead_letter_records": len(dead_letters)
    }

    reconciled = (
        len(unique_events)
        + len(dead_letters)
        + duplicate_count
    )

    metrics["record_count_difference"] = (
        source_count - reconciled
    )

    if metrics["record_count_difference"] != 0:
        raise RuntimeError(
            "Event identity reconciliation failed"
        )

    all_ids = [
        event["event_id"]
        for event in unique_events + dead_letters
    ]

    if len(all_ids) != len(set(all_ids)):
        raise RuntimeError(
            "Duplicate output event identities"
        )

    return {
        "accepted": unique_events,
        "dead_letters": dead_letters,
        "metrics": metrics
    }
