import json
import time

from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient

from src.settings import load_config


class KafkaDeliveryError(RuntimeError):
    """Raised when Kafka delivery cannot be confirmed."""


def get_topic_name(logical_name):
    """Resolve an approved Kafka topic from configuration."""

    topics = load_config()["kafka"]["topics"]

    if logical_name not in topics:
        raise ValueError(
            f"Unknown Kafka topic: {logical_name}"
        )

    return topics[logical_name]["name"]


def base_config(client_id):
    """Build common Kafka connection settings."""

    return {
        "bootstrap.servers": (
            load_config()["kafka"]["bootstrap_servers"]
        ),
        "client.id": client_id,
        "socket.timeout.ms": 10000
    }


def get_admin_client(client_id="mobility-admin"):

    return AdminClient(base_config(client_id))


def get_producer(client_id="mobility-producer"):
    """Create a resource-conscious idempotent producer."""

    return Producer({
        **base_config(client_id),
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "lz4",
        "linger.ms": 10,
        "message.timeout.ms": 30000,
        "request.timeout.ms": 10000,
        "queue.buffering.max.messages": 10000,
        "queue.buffering.max.kbytes": 32768
    })


def get_consumer(group_id, client_id="mobility-consumer"):
    """Create a consumer with explicit offset management."""

    if not isinstance(group_id, str) or not group_id.strip():
        raise ValueError("Consumer group ID is required")

    return Consumer({
        **base_config(client_id),
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
        "session.timeout.ms": 15000,
        "queued.max.messages.kbytes": 16384
    })


def publish_json_batch(logical_name, events, timeout=60):
    """Publish a bounded batch and verify delivery callbacks."""

    topic = get_topic_name(logical_name)

    if not isinstance(events, (list, tuple)):
        raise ValueError("Events must be a list or tuple")

    if not 1 <= len(events) <= 10000:
        raise ValueError("Batch must contain 1 to 10000 events")

    if timeout <= 0:
        raise ValueError("Timeout must be positive")

    prepared = []
    total_bytes = 0

    # Validate all input before publishing any messages.
    for key, event in events:

        if not isinstance(key, str) or not key.strip():
            raise ValueError("Event key must be non-empty")

        if not isinstance(event, dict):
            raise ValueError("Event must be a dictionary")

        key_bytes = key.encode("utf-8")

        value_bytes = json.dumps(
            event,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":")
        ).encode("utf-8")

        size = len(key_bytes) + len(value_bytes)

        if size > 512 * 1024:
            raise ValueError("Event exceeds size limit")

        total_bytes += size

        if total_bytes > 16 * 1024 * 1024:
            raise ValueError("Batch exceeds 16 MiB")

        prepared.append((key_bytes, value_bytes))

    producer = get_producer()

    delivered = {}
    errors = []

    deadline = time.monotonic() + timeout

    def delivery_callback(error, message, index):

        if error is not None:
            errors.append(str(error))
            return

        delivered[index] = {
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset()
        }

    for index, (key, value) in enumerate(prepared):

        while True:

            remaining = deadline - time.monotonic()

            if remaining <= 0:
                raise KafkaDeliveryError(
                    "Producer enqueue timeout"
                )

            try:
                producer.produce(
                    topic,
                    key=key,
                    value=value,
                    on_delivery=lambda err, msg, i=index:
                        delivery_callback(err, msg, i)
                )

                break

            except BufferError:
                producer.poll(min(0.1, remaining))

        producer.poll(0)

    remaining = producer.flush(
        max(0, deadline - time.monotonic())
    )

    if remaining or errors or len(delivered) != len(prepared):
        raise KafkaDeliveryError(
            f"Delivery incomplete: "
            f"confirmed={len(delivered)}, "
            f"pending={remaining}, "
            f"errors={errors[:5]}"
        )

    return [
        delivered[index]
        for index in range(len(prepared))
    ]
