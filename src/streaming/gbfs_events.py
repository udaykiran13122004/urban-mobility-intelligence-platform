from datetime import datetime, timezone

from src.settings import load_config


SCHEMA_VERSION = "1.0"
SOURCE_SYSTEM = "citibike"


class EventValidationError(ValueError):
    """Raised when a station record is invalid."""


def utc_timestamp(value):

    return datetime.fromtimestamp(
        value, timezone.utc
    ).isoformat()


def text_field(record, field, required=False):

    value = record.get(field)

    if value is None and not required:
        return None

    if not isinstance(value, str):
        raise EventValidationError(
            f"Invalid text field: {field}"
        )

    value = value.strip()

    if required and not value:
        raise EventValidationError(
            f"Missing required field: {field}"
        )

    return value or None


def integer_field(record, field, required=False):

    value = record.get(field)

    if value is None and not required:
        return None

    if type(value) is not int or value < 0:
        raise EventValidationError(
            f"Invalid non-negative integer: {field}"
        )

    return value


def binary_field(record, field):

    value = integer_field(
        record, field, required=True
    )

    if value not in (0, 1):
        raise EventValidationError(
            f"Invalid binary field: {field}"
        )

    return bool(value)


def coordinate_field(record, field, lower, upper):

    value = record.get(field)

    if (
        type(value) not in (int, float)
        or not lower <= value <= upper
    ):
        raise EventValidationError(
            f"Invalid coordinate: {field}"
        )

    return float(value)


def normalize_information(record):

    is_charging = record.get("is_charging")

    if (
        is_charging is not None
        and type(is_charging) is not bool
    ):
        raise EventValidationError(
            "Invalid is_charging field"
        )

    return {
        "station_id": text_field(
            record, "station_id", required=True
        ),
        "name": text_field(
            record, "name", required=True
        ),
        "short_name": text_field(
            record, "short_name"
        ),
        "region_id": text_field(
            record, "region_id"
        ),
        "capacity": integer_field(
            record, "capacity"
        ),
        "lat": coordinate_field(
            record, "lat", -90, 90
        ),
        "lon": coordinate_field(
            record, "lon", -180, 180
        ),
        "is_charging": is_charging
    }, []


def normalize_vehicle_types(record):

    entries = record.get("vehicle_types_available")

    if entries is None:
        return None

    if not isinstance(entries, list):
        raise EventValidationError(
            "Invalid vehicle type inventory"
        )

    normalized = []
    identifiers = set()

    for entry in entries:

        if not isinstance(entry, dict):
            raise EventValidationError(
                "Invalid vehicle type record"
            )

        vehicle_id = text_field(
            entry, "vehicle_type_id", required=True
        )

        if vehicle_id in identifiers:
            raise EventValidationError(
                "Duplicate vehicle type identifier"
            )

        identifiers.add(vehicle_id)

        normalized.append({
            "vehicle_type_id": vehicle_id,
            "count": integer_field(
                entry, "count", required=True
            )
        })

    return sorted(
        normalized,
        key=lambda item: item["vehicle_type_id"]
    )


def normalize_status(record, source_timestamp, quality):

    data = {
        "station_id": text_field(
            record, "station_id", required=True
        )
    }

    for field in [
        "num_bikes_available",
        "num_docks_available"
    ]:
        data[field] = integer_field(
            record, field, required=True
        )

    for field in [
        "num_bikes_disabled",
        "num_docks_disabled",
        "num_ebikes_available",
        "num_scooters_available",
        "num_scooters_unavailable"
    ]:
        data[field] = integer_field(
            record, field
        )

    for field in [
        "is_installed",
        "is_renting",
        "is_returning"
    ]:
        data[field] = binary_field(record, field)

    data["vehicle_types_available"] = (
        normalize_vehicle_types(record)
    )

    flags = []

    reported = record.get("last_reported")

    data["last_reported"] = None
    data["station_reported_at_utc"] = None

    if reported is None:

        flags.append("MISSING_STATION_REPORT_TIME")

    elif type(reported) is not int or reported <= 0:

        flags.append("INVALID_STATION_REPORT_TIME")

    else:

        data["last_reported"] = reported

        age = source_timestamp - reported

        if age < -quality["max_future_skew_seconds"]:

            flags.append("FUTURE_STATION_REPORT")

        elif age > quality["max_report_age_seconds"]:

            flags.append("STALE_STATION_REPORT")

        else:

            data["station_reported_at_utc"] = (
                utc_timestamp(reported)
            )

    return data, flags


def build_events(snapshot, feed_name):

    if feed_name not in {
        "station_information",
        "station_status"
    }:
        raise ValueError("Unsupported GBFS event type")

    document = snapshot.document

    source_timestamp = document["last_updated"]

    quality = load_config()["gbfs"]["quality"]

    stations = document["data"]["stations"]

    common = {
        "schema_version": SCHEMA_VERSION,
        "source_system": SOURCE_SYSTEM,
        "event_type": feed_name,
        "gbfs_version": document["version"],
        "source_last_updated": source_timestamp,
        "source_updated_at_utc": utc_timestamp(
            source_timestamp
        ),
        "source_ttl_seconds": document["ttl"],
        "ingested_at_utc": snapshot.fetched_at_utc,
        "snapshot_sha256": snapshot.sha256
    }

    accepted = []
    rejected = []

    for index, record in enumerate(stations):

        try:

            if not isinstance(record, dict):
                raise EventValidationError(
                    "Station record must be an object"
                )

            if feed_name == "station_information":

                data, flags = normalize_information(
                    record
                )

            else:

                data, flags = normalize_status(
                    record,
                    source_timestamp,
                    quality
                )

            accepted.append({
                **common,
                "record_index": index,
                "station_id": data["station_id"],
                "quality_flags": flags,
                "data": data
            })

        except EventValidationError as error:

            rejected.append({
                **common,
                "event_type": "dead_letter",
                "original_event_type": feed_name,
                "record_index": index,
                "error_type": type(error).__name__,
                "error_message": str(error),
                "raw_record": record
            })

    if len(accepted) + len(rejected) != len(stations):
        raise RuntimeError(
            "GBFS event reconciliation failed"
        )

    return accepted, rejected
