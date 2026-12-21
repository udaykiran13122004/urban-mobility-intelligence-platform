import argparse
import fcntl
import json
import logging
import time
import uuid

from datetime import datetime, timezone

from src.settings import load_config, get_data_root
from src.streaming.gbfs_client import GBFSClient

from src.streaming.snapshot_store import (
    archive_snapshot,
    write_synced
)

from src.streaming.publish_gbfs import publish_snapshot


logger = logging.getLogger(__name__)


def utc_now():

    return datetime.now(
        timezone.utc
    ).isoformat()


def audit_root():

    return (
        get_data_root()
        / load_config()["storage"]["audit"]
        / "gbfs"
    )


def save_audit(record):

    destination = (
        audit_root()
        / "polling"
        / f"{uuid.uuid4().hex}.json"
    )

    destination.parent.mkdir(
        parents=True, exist_ok=True
    )

    write_synced(
        destination,
        json.dumps(
            record,
            indent=4,
            allow_nan=False
        ).encode("utf-8")
    )

    logger.info("Audit saved: %s", destination)


def recover_pending(recovered):

    root = (
        get_data_root()
        / load_config()["gbfs"]["archive"]["directory"]
    )

    for feed_name in [
        "station_information",
        "station_status"
    ]:

        directories = sorted(
            (root / f"feed={feed_name}").glob(
                "source_date=*/snapshot=*"
            )
        )

        for directory in directories:

            receipt_path = (
                audit_root()
                / "publications"
                / f"feed={feed_name}"
                / f"{directory.name}.json"
            )

            if receipt_path.exists():
                continue

            logger.info(
                "Recovering unpublished snapshot: %s",
                directory
            )

            result = publish_snapshot(directory)

            recovered.append({
                "feed_name": feed_name,
                "archive_directory": str(directory),
                "status": result["status"],
                "receipt_path": result["receipt_path"],
                "newly_published_events": (
                    sum(
                        topic["event_count"]
                        for topic in result["receipt"]["topics"].values()
                    )
                    if result["status"] == "PUBLISHED"
                    else 0
                )
            })


def process_feed(client, feed_name, feeds, stages):

    snapshot = client.fetch_station_feed(
        feed_name,
        feeds
    )

    archived = archive_snapshot(
        snapshot, feed_name
    )

    stage = {
        "feed_name": feed_name,
        "archive_status": archived["status"],
        "archive_directory": archived["directory"],
        "snapshot_sha256": snapshot.sha256,
        "source_last_updated": (
            snapshot.document["last_updated"]
        ),
        "source_ttl": snapshot.document["ttl"]
    }

    stages.append(stage)

    result = publish_snapshot(
        archived["directory"]
    )

    receipt = result["receipt"]

    acknowledged = sum(
        topic["event_count"]
        for topic in receipt["topics"].values()
    )

    stage.update({
        "publication_status": result["status"],
        "receipt_path": result["receipt_path"],
        "metrics": receipt["metrics"],
        "newly_published_events": (
            acknowledged
            if result["status"] == "PUBLISHED"
            else 0
        )
    })

    logger.info(
        "%s | Archive: %s | Publication: %s | New events: %s",
        feed_name,
        archived["status"],
        result["status"],
        stage["newly_published_events"]
    )

    return snapshot.document["ttl"]


def run_polling(cycles, recover_only=False):

    config = load_config()["gbfs"]["polling"]

    if not 1 <= cycles <= 120:
        raise ValueError(
            "Cycles must be between 1 and 120"
        )

    run_id = uuid.uuid4().hex

    run = {
        "run_id": run_id,
        "stage": "RUN",
        "started_at_utc": utc_now(),
        "requested_cycles": cycles,
        "recover_only": recover_only,
        "completed_cycles": 0,
        "newly_published_events": 0,
        "recovered_snapshots": [],
        "status": "SUCCESS"
    }

    try:

        recover_pending(
            run["recovered_snapshots"]
        )

        logger.info(
            "Recovered snapshots: %s",
            len(run["recovered_snapshots"])
        )

        if recover_only:
            return run

        client = GBFSClient()

        feeds = None

        next_discovery = 0
        next_information = 0
        next_status = 0

        for number in range(1, cycles + 1):

            wait = max(
                0,
                next_status - time.monotonic()
            )

            if wait > 0:

                logger.info(
                    "Waiting %.1f seconds for next poll",
                    wait
                )

                time.sleep(wait)

            cycle = {
                "run_id": run_id,
                "stage": "POLLING_CYCLE",
                "cycle_number": number,
                "started_at_utc": utc_now(),
                "status": "SUCCESS",
                "feeds": []
            }

            started = time.monotonic()

            logger.info(
                "Starting polling cycle %s/%s",
                number, cycles
            )

            try:

                if (
                    feeds is None
                    or time.monotonic() >= next_discovery
                ):

                    discovery, feeds = (
                        client.discover_feeds()
                    )

                    archived = archive_snapshot(
                        discovery, "discovery"
                    )

                    cycle["discovery"] = archived

                    next_discovery = (
                        time.monotonic()
                        + max(
                            config["discovery_interval_seconds"],
                            discovery.document["ttl"]
                        )
                    )

                if time.monotonic() >= next_information:

                    ttl = process_feed(
                        client,
                        "station_information",
                        feeds,
                        cycle["feeds"]
                    )

                    next_information = (
                        time.monotonic()
                        + max(
                            config[
                                "station_information_interval_seconds"
                            ],
                            ttl
                        )
                    )

                ttl = process_feed(
                    client,
                    "station_status",
                    feeds,
                    cycle["feeds"]
                )

                next_status = (
                    time.monotonic()
                    + max(
                        config["station_status_interval_seconds"],
                        ttl
                    )
                )

                run["completed_cycles"] += 1

            except KeyboardInterrupt:

                cycle["status"] = "INTERRUPTED"
                raise

            except Exception as error:

                cycle["status"] = "FAILED"

                cycle["error_type"] = type(error).__name__

                cycle["error_message"] = str(error)

                raise

            finally:

                count = sum(
                    stage.get("newly_published_events", 0)
                    for stage in cycle["feeds"]
                )

                cycle["newly_published_events"] = count

                run["newly_published_events"] += count

                cycle["finished_at_utc"] = utc_now()

                cycle["duration_seconds"] = round(
                    time.monotonic() - started, 3
                )

                save_audit(cycle)

    except KeyboardInterrupt:

        run["status"] = "INTERRUPTED"
        raise

    except Exception as error:

        run["status"] = "FAILED"

        run["error_type"] = type(error).__name__

        run["error_message"] = str(error)

        raise

    finally:

        run["recovered_events"] = sum(
            item["newly_published_events"]
            for item in run["recovered_snapshots"]
        )

        run["total_newly_published_events"] = (
            run["newly_published_events"]
            + run["recovered_events"]
        )

        run["finished_at_utc"] = utc_now()

        save_audit(run)

    return run


def main():

    parser = argparse.ArgumentParser(
        description="GBFS live ingestion and recovery"
    )

    parser.add_argument(
        "--cycles",
        type=int,
        default=load_config()["gbfs"]["polling"][
            "default_cycles"
        ]
    )

    parser.add_argument(
        "--recover-only",
        action="store_true"
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s"
    )

    root = audit_root()

    root.mkdir(parents=True, exist_ok=True)

    # Prevent simultaneous polling processes.
    lock_path = root / ".producer.lock"

    with lock_path.open("a") as lock:

        try:

            fcntl.flock(
                lock.fileno(),
                fcntl.LOCK_EX | fcntl.LOCK_NB
            )

        except BlockingIOError as error:

            raise RuntimeError(
                "Another GBFS polling process is running"
            ) from error

        try:

            result = run_polling(
                args.cycles,
                recover_only=args.recover_only
            )

        except KeyboardInterrupt:

            logger.info(
                "GBFS producer stopped by user"
            )

            raise SystemExit(130)

        finally:

            fcntl.flock(
                lock.fileno(),
                fcntl.LOCK_UN
            )

    print("=" * 60)
    print(json.dumps(result, indent=4))
    print("GBFS POLLING PIPELINE: PASSED")
    print("=" * 60)


if __name__ == "__main__":
    main()
