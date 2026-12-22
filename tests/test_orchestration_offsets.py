import json
import tempfile
import unittest

from pathlib import Path
from unittest.mock import Mock, patch

from src.orchestration.streaming_offsets import (
    read_committed_offsets,
    validate_offsets
)


class StreamingOffsetTests(unittest.TestCase):

    def setUp(self):

        temporary = tempfile.TemporaryDirectory()

        self.addCleanup(temporary.cleanup)

        self.root = Path(temporary.name)

        self.checkpoint = self.root / "checkpoint"

        (self.checkpoint / "commits").mkdir(
            parents=True
        )

        (self.checkpoint / "offsets").mkdir()

        self.offsets = {
            "test-topic": {"0": 12}
        }

        self.write_batch(7)

    def write_batch(self, batch_id):

        (self.checkpoint / "commits" / str(batch_id)).write_text(
            "v1\n{}"
        )

        (self.checkpoint / "offsets" / str(batch_id)).write_text(
            "v1\n{}\n" + json.dumps(self.offsets) + "\n"
        )

    def test_latest_committed_batch(self):

        self.write_batch(6)
        self.write_batch(10)

        batch_id, offsets = read_committed_offsets(
            self.checkpoint
        )

        self.assertEqual(batch_id, 10)
        self.assertEqual(offsets, self.offsets)

    def test_missing_committed_batch(self):

        (self.checkpoint / "commits" / "7").unlink()

        with self.assertRaisesRegex(
            RuntimeError, "No committed"
        ):
            read_committed_offsets(self.checkpoint)

    def test_invalid_checkpoint_format(self):

        (self.checkpoint / "offsets" / "7").write_text(
            "invalid-format"
        )

        with self.assertRaisesRegex(
            RuntimeError, "Unexpected checkpoint"
        ):
            read_committed_offsets(self.checkpoint)

    def test_uncommitted_batch_rejected(self):

        (self.checkpoint / "offsets" / "8").write_text(
            "v1\n{}\n" + json.dumps(self.offsets)
        )

        with self.assertRaisesRegex(
            RuntimeError, "Uncommitted batches"
        ):
            read_committed_offsets(self.checkpoint)

    def check_offsets(self, low, high, caught_up=False):

        config = {
            "spark_streaming": {
                "checkpoint_directory": "checkpoint",
                "source_topics": ["status"]
            },
            "kafka": {
                "topics": {
                    "status": {
                        "name": "test-topic",
                        "partitions": 1
                    }
                }
            }
        }

        consumer = Mock()

        consumer.get_watermark_offsets.return_value = (
            low, high
        )

        with patch.multiple(
            "src.orchestration.streaming_offsets",
            load_config=Mock(return_value=config),
            get_data_root=Mock(return_value=self.root),
            get_consumer=Mock(return_value=consumer)
        ):

            try:
                validate_offsets(caught_up)

            finally:
                consumer.close.assert_called_once()

    def test_caught_up_offsets(self):

        self.check_offsets(0, 12, True)

    def test_available_lag(self):

        self.check_offsets(0, 20)

    def test_required_zero_lag(self):

        with self.assertRaisesRegex(
            RuntimeError, "Unprocessed offsets"
        ):
            self.check_offsets(0, 20, True)

    def test_expired_kafka_offsets(self):

        with self.assertRaisesRegex(
            RuntimeError, "Offset unavailable"
        ):
            self.check_offsets(13, 20)

    def test_broker_offset_rewind(self):

        with self.assertRaisesRegex(
            RuntimeError, "Offset unavailable"
        ):
            self.check_offsets(0, 10)


if __name__ == "__main__":
    unittest.main()
