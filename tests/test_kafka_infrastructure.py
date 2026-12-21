import json
import unittest

from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock, patch

import src.streaming.kafka_client as client
import src.streaming.create_topics as topics

from src.streaming.validate_topics import (
    validate_topics,
    KafkaConfigurationError
)


CONFIG = {
    "bootstrap_servers": "127.0.0.1:9092",
    "internal_bootstrap_servers": "kafka:19092",
    "container_name": "mobility-kafka",
    "replication_factor": 1,
    "segment_bytes": 16777216,
    "topics": {
        "smoke_test": {
            "name": "mobility.smoke-test.v1",
            "partitions": 1,
            "retention_ms": 86400000,
            "retention_bytes": 16777216
        }
    }
}

TOPIC = "mobility.smoke-test.v1"


class KafkaClientTests(unittest.TestCase):

    def setUp(self):

        self.enterContext(
            patch.object(
                client,
                "load_config",
                return_value={"kafka": deepcopy(CONFIG)}
            )
        )

    def test_topic_resolution(self):

        self.assertEqual(
            client.get_topic_name("smoke_test"),
            TOPIC
        )

    def test_unknown_topic_rejected(self):

        with self.assertRaises(ValueError):
            client.get_topic_name("unknown")

    def test_producer_configuration(self):

        with patch.object(client, "Producer") as constructor:

            client.get_producer()

            config = constructor.call_args.args[0]

            self.assertEqual(config["acks"], "all")
            self.assertTrue(config["enable.idempotence"])
            self.assertEqual(config["compression.type"], "lz4")
            self.assertEqual(
                config["queue.buffering.max.kbytes"],
                32768
            )

    def test_consumer_configuration(self):

        with patch.object(client, "Consumer") as constructor:

            client.get_consumer("test-group")

            config = constructor.call_args.args[0]

            self.assertEqual(config["group.id"], "test-group")
            self.assertFalse(config["enable.auto.commit"])
            self.assertFalse(config["enable.auto.offset.store"])
            self.assertFalse(
                config["allow.auto.create.topics"]
            )

    def test_invalid_consumer_group(self):

        with self.assertRaises(ValueError):
            client.get_consumer("")

    def test_admin_configuration(self):

        with patch.object(client, "AdminClient") as constructor:

            client.get_admin_client()

            config = constructor.call_args.args[0]

            self.assertEqual(
                config["bootstrap.servers"],
                CONFIG["bootstrap_servers"]
            )

    def test_invalid_batches(self):

        cases = [
            [],
            None,
            [("", {"value": 1})],
            [("key", "invalid-payload")],
            [("key", {"value": float("nan")})],
            [("key", {"value": "x" * 600000})],
            [("key", {})] * 10001
        ]

        with patch.object(client, "get_producer") as producer:

            for events in cases:

                with self.subTest(events_type=type(events)):

                    with self.assertRaises(ValueError):
                        client.publish_json_batch(
                            "smoke_test", events
                        )

            producer.assert_not_called()

    def test_batch_validation_before_publication(self):

        events = [
            ("valid", {"sequence": 1}),
            ("", {"sequence": 2})
        ]

        with patch.object(client, "get_producer") as producer:

            with self.assertRaises(ValueError):
                client.publish_json_batch(
                    "smoke_test", events
                )

            producer.assert_not_called()

    def test_invalid_timeout(self):

        with self.assertRaises(ValueError):

            client.publish_json_batch(
                "smoke_test",
                [("key", {})],
                timeout=0
            )

    def test_successful_batch_delivery(self):

        producer = Mock()
        producer.flush.return_value = 0

        received = []

        def deliver(topic, key, value, on_delivery):

            received.append(
                (key.decode(), json.loads(value))
            )

            message = Mock()
            message.topic.return_value = topic
            message.partition.return_value = 0
            message.offset.return_value = (
                len(received) - 1
            )

            on_delivery(None, message)

        producer.produce.side_effect = deliver

        events = [
            ("station-1", {"sequence": 1}),
            ("station-1", {"sequence": 2})
        ]

        with patch.object(
            client, "get_producer", return_value=producer
        ):

            result = client.publish_json_batch(
                "smoke_test", events
            )

        self.assertEqual(received, events)

        self.assertEqual(
            [item["offset"] for item in result],
            [0, 1]
        )

    def test_queue_backpressure_recovery(self):

        producer = Mock()
        producer.flush.return_value = 0

        message = Mock()
        message.topic.return_value = TOPIC
        message.partition.return_value = 0
        message.offset.return_value = 15

        def deliver(topic, key, value, on_delivery):

            if producer.produce.call_count == 1:
                raise BufferError("Queue full")

            on_delivery(None, message)

        producer.produce.side_effect = deliver

        with patch.object(
            client, "get_producer", return_value=producer
        ):

            result = client.publish_json_batch(
                "smoke_test",
                [("key", {"value": 1})]
            )

        self.assertEqual(result[0]["offset"], 15)
        self.assertEqual(producer.produce.call_count, 2)
        self.assertTrue(producer.poll.called)

    def test_delivery_failure(self):

        producer = Mock()
        producer.flush.return_value = 0

        def fail(topic, key, value, on_delivery):
            on_delivery("Simulated delivery failure", None)

        producer.produce.side_effect = fail

        with patch.object(
            client, "get_producer", return_value=producer
        ):

            with self.assertRaises(client.KafkaDeliveryError):

                client.publish_json_batch(
                    "smoke_test", [("key", {})]
                )

    def test_pending_delivery(self):

        producer = Mock()
        producer.flush.return_value = 1

        with patch.object(
            client, "get_producer", return_value=producer
        ):

            with self.assertRaises(client.KafkaDeliveryError):

                client.publish_json_batch(
                    "smoke_test", [("key", {})]
                )

    def test_missing_delivery_confirmation(self):

        producer = Mock()
        producer.flush.return_value = 0

        with patch.object(
            client, "get_producer", return_value=producer
        ):

            with self.assertRaises(client.KafkaDeliveryError):

                client.publish_json_batch(
                    "smoke_test", [("key", {})]
                )


class KafkaTopicValidationTests(unittest.TestCase):

    def setUp(self):

        self.config = deepcopy(CONFIG)

        self.partition = SimpleNamespace(
            error=None,
            leader=1,
            replicas=[1],
            isrs=[1]
        )

        self.topic = SimpleNamespace(
            error=None,
            partitions={0: self.partition}
        )

        self.metadata = SimpleNamespace(
            cluster_id="test-cluster",
            topics={TOPIC: self.topic}
        )

        self.settings = {
            "cleanup.policy": "delete",
            "retention.ms": "86400000",
            "retention.bytes": "16777216",
            "segment.bytes": "16777216",
            "min.insync.replicas": "1"
        }

        self.admin = Mock()

        self.admin.list_topics.return_value = self.metadata

        def describe(resources, **kwargs):

            entries = {
                key: SimpleNamespace(value=value)
                for key, value in self.settings.items()
            }

            futures = {}

            for resource in resources:

                future = Mock()
                future.result.return_value = entries
                futures[resource] = future

            return futures

        self.admin.describe_configs.side_effect = describe

    def validate(self):

        with patch("builtins.print"):

            return validate_topics(
                config=self.config,
                admin=self.admin
            )

    def test_valid_topic_configuration(self):

        result = self.validate()

        self.assertEqual(result["status"], "SUCCESS")
        self.assertEqual(result["validated_topics"], 1)
        self.assertEqual(result["validated_partitions"], 1)

    def test_missing_topic(self):

        self.metadata.topics.clear()

        with self.assertRaises(KafkaConfigurationError):
            self.validate()

    def test_partition_count_mismatch(self):

        self.config["topics"]["smoke_test"]["partitions"] = 3

        with self.assertRaises(KafkaConfigurationError):
            self.validate()

    def test_unavailable_leader(self):

        self.partition.leader = -1

        with self.assertRaises(KafkaConfigurationError):
            self.validate()

    def test_replication_mismatch(self):

        self.partition.replicas = [1, 2]

        with self.assertRaises(KafkaConfigurationError):
            self.validate()

    def test_unhealthy_isr(self):

        self.partition.isrs = []

        with self.assertRaises(KafkaConfigurationError):
            self.validate()

    def test_retention_mismatch(self):

        self.settings["retention.bytes"] = "999999"

        with self.assertRaises(KafkaConfigurationError):
            self.validate()

    def test_missing_configuration(self):

        del self.settings["cleanup.policy"]

        with self.assertRaises(KafkaConfigurationError):
            self.validate()


class KafkaTopicInitializationTests(unittest.TestCase):

    def test_idempotent_creation_command(self):

        with (
            patch.object(
                topics,
                "load_config",
                return_value={"kafka": deepcopy(CONFIG)}
            ),
            patch.object(
                topics, "kafka_topics_command"
            ) as command,
            patch("builtins.print")
        ):

            topics.create_topics()

        command.assert_called_once()

        arguments = command.call_args.args[1]

        self.assertIn("--create", arguments)
        self.assertIn("--if-not-exists", arguments)
        self.assertIn(TOPIC, arguments)
        self.assertIn(
            "retention.bytes=16777216", arguments
        )


if __name__ == "__main__":
    unittest.main()
