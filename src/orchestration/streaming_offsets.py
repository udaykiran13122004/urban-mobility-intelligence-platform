import argparse
import json
import uuid

from confluent_kafka import TopicPartition

from src.settings import load_config, get_data_root
from src.streaming.kafka_client import get_consumer


def read_committed_offsets(checkpoint):

    commits = [
        int(path.name)
        for path in (checkpoint / "commits").iterdir()
        if path.is_file() and path.name.isdigit()
    ]

    if not commits:
        raise RuntimeError("No committed streaming batch")

    batch_id = max(commits)

    offsets = checkpoint / "offsets" / str(batch_id)

    lines = offsets.read_text(
        encoding="utf-8"
    ).splitlines()

    if len(lines) != 3 or lines[0] != "v1":
        raise RuntimeError("Unexpected checkpoint offset format")

    pending = [
        int(path.name)
        for path in (checkpoint / "offsets").iterdir()
        if path.name.isdigit()
        and int(path.name) > batch_id
    ]

    if pending:
        raise RuntimeError(
            f"Uncommitted batches require inspection: {pending}"
        )

    return batch_id, json.loads(lines[2])


def validate_offsets(require_caught_up=False):

    config = load_config()

    streaming = config["spark_streaming"]

    checkpoint = (
        get_data_root()
        / streaming["checkpoint_directory"]
    )

    batch_id, offsets = read_committed_offsets(checkpoint)

    consumer = get_consumer(
        group_id=f"orchestration-{uuid.uuid4().hex}"
    )

    total_lag = 0

    try:

        for logical in streaming["source_topics"]:

            topic = config["kafka"]["topics"][logical]

            name = topic["name"]

            for partition in range(topic["partitions"]):

                committed = offsets[name][str(partition)]

                low, high = consumer.get_watermark_offsets(
                    TopicPartition(name, partition),
                    timeout=10
                )

                if not low <= committed <= high:

                    raise RuntimeError(
                        f"Offset unavailable: {name}:{partition}"
                    )

                lag = high - committed
                total_lag += lag

                print(
                    name, partition,
                    "| Earliest:", low,
                    "| Committed:", committed,
                    "| Latest:", high,
                    "| Lag:", lag
                )

    finally:
        consumer.close()

    if require_caught_up and total_lag != 0:
        raise RuntimeError(f"Unprocessed offsets: {total_lag}")

    print("Last committed batch:", batch_id)
    print("Total offset lag:", total_lag)
    print("STREAMING OFFSET CONTINUITY: PASSED")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--require-caught-up",
        action="store_true"
    )

    args = parser.parse_args()

    validate_offsets(args.require_caught_up)


if __name__ == "__main__":
    main()
