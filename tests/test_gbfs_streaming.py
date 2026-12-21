import copy
import hashlib
import io
import json
import os
import tempfile
import unittest

from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

from src.settings import load_config

from src.streaming.gbfs_client import (
    GBFSClient,
    GBFSSnapshot,
    GBFSError,
    GBFSValidationError
)

from src.streaming.gbfs_events import (
    normalize_information,
    normalize_status,
    EventValidationError
)

from src.streaming.event_identity import resolve_events

from src.streaming.snapshot_store import (
    archive_snapshot,
    load_snapshot,
    SnapshotIntegrityError
)

from src.streaming.publish_gbfs import (
    publish_snapshot,
    build_batches
)

from src.streaming.kafka_client import (
    get_topic_name,
    KafkaDeliveryError
)

from src.streaming.run_gbfs import (
    recover_pending,
    run_polling
)


URL = "https://gbfs.lyft.com/test"

SOURCE_TIME = 1797852851

INFORMATION = {
    "station_id": "station-A",
    "name": "Test Station",
    "short_name": "0012.01",
    "region_id": "71",
    "capacity": 30,
    "lat": 40.75,
    "lon": -73.98,
    "is_charging": False
}

STATUS = {
    "station_id": "station-A",
    "num_bikes_available": 12,
    "num_docks_available": 18,
    "is_installed": 1,
    "is_renting": 1,
    "is_returning": 1,
    "last_reported": SOURCE_TIME - 30,
    "vehicle_types_available": [
        {"vehicle_type_id": "1", "count": 12}
    ]
}


def make_snapshot(
    records=None,
    timestamp=SOURCE_TIME,
    fetched_at="2026-12-21T11:35:00+00:00",
    indent=None
):

    if records is None:
        records = [INFORMATION]

    document = {
        "version": "2.3",
        "ttl": 60,
        "last_updated": timestamp,
        "data": {
            "stations": records
        }
    }

    payload = json.dumps(
        document,
        indent=indent
    ).encode("utf-8")

    return GBFSSnapshot(
        url=URL,
        document=document,
        payload=payload,
        fetched_at_utc=fetched_at,
        status_code=200,
        size_bytes=len(payload),
        sha256=hashlib.sha256(payload).hexdigest()
    )


class FakeResponse(io.BytesIO):

    status = 200

    def geturl(self):
        return URL


class GBFSClientTests(unittest.TestCase):

    def setUp(self):

        config = copy.deepcopy(
            load_config()["gbfs"]
        )

        self.client = GBFSClient(config)

        self.client.opener = Mock()

        self.sleep = patch(
            "src.streaming.gbfs_client.time.sleep"
        )

        self.mock_sleep = self.sleep.start()

        self.addCleanup(self.sleep.stop)

    def response(self, document=None):

        if document is None:
            document = make_snapshot().document

        return FakeResponse(
            json.dumps(document).encode("utf-8")
        )

    def http_error(self, code, headers=None):

        return HTTPError(
            URL,
            code,
            "Test HTTP failure",
            headers or {},
            io.BytesIO()
        )

    def test_successful_request(self):

        self.client.opener.open.return_value = (
            self.response()
        )

        result = self.client.fetch_json(URL)

        self.assertEqual(result.status_code, 200)

        self.assertEqual(
            result.sha256,
            hashlib.sha256(result.payload).hexdigest()
        )

    def test_http_503_retry(self):

        self.client.opener.open.side_effect = [
            self.http_error(503),
            self.response()
        ]

        self.client.fetch_json(URL)

        self.assertEqual(
            self.client.opener.open.call_count, 2
        )

        self.mock_sleep.assert_called_once_with(2)

    def test_http_429_retry_after(self):

        self.client.opener.open.side_effect = [
            self.http_error(
                429, {"Retry-After": "5"}
            ),
            self.response()
        ]

        self.client.fetch_json(URL)

        self.mock_sleep.assert_called_once_with(5)

    def test_retry_delay_budget(self):

        self.client.opener.open.side_effect = (
            self.http_error(
                429, {"Retry-After": "120"}
            )
        )

        with self.assertRaises(GBFSError):

            self.client.fetch_json(URL)

        self.mock_sleep.assert_not_called()

    def test_http_404_no_retry(self):

        self.client.opener.open.side_effect = (
            self.http_error(404)
        )

        with self.assertRaises(GBFSError):

            self.client.fetch_json(URL)

        self.assertEqual(
            self.client.opener.open.call_count, 1
        )

    def test_network_retry_exhaustion(self):

        self.client.opener.open.side_effect = (
            URLError("Network unavailable")
        )

        with self.assertRaises(GBFSError):

            self.client.fetch_json(URL)

        self.assertEqual(
            self.client.opener.open.call_count, 3
        )

        self.assertEqual(
            self.mock_sleep.call_count, 2
        )

    def test_invalid_json(self):

        self.client.opener.open.return_value = (
            FakeResponse(b"invalid-json")
        )

        with self.assertRaises(GBFSValidationError):

            self.client.fetch_json(URL)

        self.mock_sleep.assert_not_called()

    def test_unexpected_version(self):

        document = {
            **make_snapshot().document,
            "version": "9.9"
        }

        self.client.opener.open.return_value = (
            self.response(document)
        )

        with self.assertRaises(GBFSValidationError):

            self.client.fetch_json(URL)

    def test_invalid_ttl(self):

        document = {
            **make_snapshot().document,
            "ttl": True
        }

        with self.assertRaises(GBFSValidationError):

            self.client.validate_document(document)

    def test_response_size_limit(self):

        self.client.http["max_response_bytes"] = 10

        self.client.opener.open.return_value = (
            self.response()
        )

        with self.assertRaises(GBFSValidationError):

            self.client.fetch_json(URL)

    def test_unapproved_endpoint(self):

        with self.assertRaises(GBFSValidationError):

            self.client.fetch_json(
                "https://example.com/feed.json"
            )

        self.client.opener.open.assert_not_called()

    def test_missing_required_feed(self):

        document = {
            **make_snapshot().document,
            "data": {"en": {"feeds": []}}
        }

        self.client.fetch_json = Mock(
            return_value=SimpleNamespace(
                document=document
            )
        )

        with self.assertRaises(GBFSValidationError):

            self.client.discover_feeds()

    def test_malformed_feed_definition(self):

        document = {
            **make_snapshot().document,
            "data": {"en": {"feeds": [None]}}
        }

        self.client.fetch_json = Mock(
            return_value=SimpleNamespace(
                document=document
            )
        )

        with self.assertRaises(GBFSValidationError):

            self.client.discover_feeds()


class GBFSEventTests(unittest.TestCase):

    def test_preserve_station_short_code(self):

        data, flags = normalize_information(
            INFORMATION
        )

        self.assertEqual(
            data["short_name"], "0012.01"
        )

        self.assertEqual(flags, [])

    def test_invalid_coordinate(self):

        with self.assertRaises(EventValidationError):

            normalize_information({
                **INFORMATION,
                "lat": 100
            })

    def test_stale_report_warning(self):

        quality = load_config()["gbfs"]["quality"]

        data, flags = normalize_status(
            {
                **STATUS,
                "last_reported": 86400
            },
            SOURCE_TIME,
            quality
        )

        self.assertIn(
            "STALE_STATION_REPORT", flags
        )

        self.assertEqual(
            data["last_reported"], 86400
        )

        self.assertIsNone(
            data["station_reported_at_utc"]
        )

    def test_negative_vehicle_count(self):

        quality = load_config()["gbfs"]["quality"]

        with self.assertRaises(EventValidationError):

            normalize_status(
                {
                    **STATUS,
                    "num_bikes_available": -1
                },
                SOURCE_TIME,
                quality
            )

    def test_deterministic_replay_identity(self):

        first = resolve_events(
            make_snapshot(),
            "station_information"
        )

        second = resolve_events(
            make_snapshot(
                fetched_at="2026-12-21T11:40:00+00:00",
                indent=4
            ),
            "station_information"
        )

        self.assertEqual(
            first["accepted"][0]["event_id"],
            second["accepted"][0]["event_id"]
        )

    def test_duplicate_and_conflict_resolution(self):

        records = [
            INFORMATION,
            INFORMATION,
            {**INFORMATION, "station_id": "B"},
            {
                **INFORMATION,
                "station_id": "B",
                "capacity": 99
            }
        ]

        result = resolve_events(
            make_snapshot(records),
            "station_information"
        )

        metrics = result["metrics"]

        self.assertEqual(
            metrics["accepted_records"], 1
        )

        self.assertEqual(
            metrics["conflicting_records"], 2
        )

        self.assertEqual(
            metrics["duplicate_records_suppressed"], 1
        )

        self.assertEqual(
            metrics["record_count_difference"], 0
        )


class GBFSStoragePublicationTests(unittest.TestCase):

    def setUp(self):

        self.temp = tempfile.TemporaryDirectory()

        self.addCleanup(self.temp.cleanup)

        self.root = Path(self.temp.name)

        environment = patch.dict(
            os.environ,
            {"MOBILITY_DATA_ROOT": str(self.root)}
        )

        environment.start()

        self.addCleanup(environment.stop)

        self.disk = patch(
            "src.streaming.snapshot_store.shutil.disk_usage",
            return_value=SimpleNamespace(
                free=20 * 1024 ** 3
            )
        )

        self.mock_disk = self.disk.start()

        self.addCleanup(self.disk.stop)

        self.offsets = defaultdict(int)

    def mock_publish(self, logical_name, events, timeout=60):

        deliveries = []

        for key, event in events:

            self.assertTrue(key)
            self.assertTrue(event["event_id"])

            offset = self.offsets[logical_name]

            self.offsets[logical_name] += 1

            deliveries.append({
                "topic": get_topic_name(logical_name),
                "partition": 0,
                "offset": offset
            })

        return deliveries

    def create_archive(self, records=None):

        return archive_snapshot(
            make_snapshot(records),
            "station_information"
        )

    def test_archive_roundtrip_and_skip(self):

        first = self.create_archive()
        second = self.create_archive()

        self.assertEqual(first["status"], "ARCHIVED")

        self.assertEqual(second["status"], "SKIPPED")

        restored = load_snapshot(first["directory"])

        self.assertEqual(
            restored.payload,
            make_snapshot().payload
        )

    def test_corrupted_manifest(self):

        result = self.create_archive()

        path = (
            Path(result["directory"])
            / "_manifest.json"
        )

        manifest = json.loads(path.read_text())

        manifest["sha256"] = "0" * 64

        path.write_text(json.dumps(manifest))

        with self.assertRaises(SnapshotIntegrityError):

            load_snapshot(result["directory"])

    def test_disk_space_guard(self):

        self.mock_disk.return_value = (
            SimpleNamespace(free=1024)
        )

        with self.assertRaises(RuntimeError):

            self.create_archive()

    def test_publication_and_replay_skip(self):

        archived = self.create_archive([
            INFORMATION,
            {
                **INFORMATION,
                "station_id": "invalid",
                "capacity": -10
            }
        ])

        with patch(
            "src.streaming.publish_gbfs.publish_json_batch",
            side_effect=self.mock_publish
        ) as producer:

            first = publish_snapshot(
                archived["directory"]
            )

            second = publish_snapshot(
                archived["directory"]
            )

        self.assertEqual(first["status"], "PUBLISHED")
        self.assertEqual(second["status"], "SKIPPED")

        self.assertEqual(producer.call_count, 2)

        self.assertEqual(
            first["receipt"]["metrics"][
                "dead_letter_records"
            ],
            1
        )

    def test_partial_failure_no_success_receipt(self):

        archived = self.create_archive([
            INFORMATION,
            {
                **INFORMATION,
                "station_id": "invalid",
                "capacity": -10
            }
        ])

        def failing_publish(
            logical_name, events, timeout=60
        ):

            if logical_name == "dead_letter":
                raise KafkaDeliveryError(
                    "Simulated partial delivery failure"
                )

            return self.mock_publish(
                logical_name, events, timeout
            )

        with patch(
            "src.streaming.publish_gbfs.publish_json_batch",
            side_effect=failing_publish
        ):

            with self.assertRaises(KafkaDeliveryError):

                publish_snapshot(
                    archived["directory"]
                )

        self.assertEqual(
            self.offsets["station_information"], 1
        )

        self.assertTrue(
            Path(archived["directory"]).exists()
        )

        self.assertEqual(
            list(
                (
                    self.root / "audit/gbfs/publications"
                ).rglob("snapshot=*.json")
            ),
            []
        )

    def test_unpublished_snapshot_recovery(self):

        self.create_archive()

        recovered = []

        with patch(
            "src.streaming.publish_gbfs.publish_json_batch",
            side_effect=self.mock_publish
        ) as producer:

            recover_pending(recovered)

            repeated = []

            recover_pending(repeated)

        self.assertEqual(len(recovered), 1)
        self.assertEqual(repeated, [])
        self.assertEqual(producer.call_count, 1)

        self.assertEqual(
            recovered[0]["newly_published_events"], 1
        )

    def test_batch_limits(self):

        messages = [
            ("station-A", {"value": index})
            for index in range(501)
        ]

        batches = build_batches(messages)

        self.assertEqual(
            [len(batch) for batch in batches],
            [500, 1]
        )

        with self.assertRaises(ValueError):

            build_batches([
                ("station-A", {"value": "x" * 524288})
            ])

    def test_polling_respects_source_ttl(self):

        clock = [0.0]

        waits = []

        def fake_sleep(seconds):

            waits.append(seconds)

            clock[0] += seconds

        def fake_feed(client, name, feeds, stages):

            stages.append({
                "feed_name": name,
                "newly_published_events": 1
            })

            return 90 if name == "station_status" else 60

        with (
            patch(
                "src.streaming.run_gbfs.GBFSClient"
            ) as client,

            patch(
                "src.streaming.run_gbfs.archive_snapshot",
                return_value={}
            ),

            patch(
                "src.streaming.run_gbfs.process_feed",
                side_effect=fake_feed
            ) as process,

            patch(
                "src.streaming.run_gbfs.time.monotonic",
                side_effect=lambda: clock[0]
            ),

            patch(
                "src.streaming.run_gbfs.time.sleep",
                side_effect=fake_sleep
            )
        ):

            client.return_value.discover_feeds.return_value = (
                make_snapshot(),
                {}
            )

            result = run_polling(cycles=3)

        self.assertEqual(waits, [90, 90])
        self.assertEqual(process.call_count, 4)
        self.assertEqual(result["completed_cycles"], 3)
        self.assertEqual(result["newly_published_events"], 4)


if __name__ == "__main__":
    unittest.main()
