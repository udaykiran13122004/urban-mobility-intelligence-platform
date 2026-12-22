from datetime import datetime, timedelta, timezone

from src.settings import load_config
from src.serving.postgres_client import get_connection


def observation_age(latest, now):

    if latest is None:
        return {
            "latest_observation_age_seconds": None,
            "future_timestamp_seconds": None
        }

    if latest.utcoffset() is None or now.utcoffset() is None:
        raise ValueError("Timezone-aware timestamps required")

    difference = (now - latest).total_seconds()

    return {
        "latest_observation_age_seconds": max(0, difference),
        "future_timestamp_seconds": max(0, -difference)
    }


def collect_freshness(now=None):

    if now is None:
        now = datetime.now(timezone.utc)

    with get_connection("reader") as connection:

        connection.execute(
            "SET TRANSACTION READ ONLY"
        )

        latest, total, fresh = connection.execute("""
            SELECT MAX(latest_observation_utc),
                   COALESCE(SUM(total_observations), 0),
                   COALESCE(SUM(fresh_observations), 0)
            FROM streaming.station_availability
        """).fetchone()

    total = int(total)
    fresh = int(fresh)

    metrics = observation_age(latest, now)

    metrics["total_observations"] = total
    metrics["fresh_observations"] = fresh

    metrics["fresh_observation_ratio"] = (
        fresh / total if total > 0 else None
    )

    return {
        "checked_at_utc": now.isoformat(),
        "latest_observation_utc": (
            latest.isoformat() if latest else None
        ),
        "metrics": metrics
    }


def collect_pipeline_health(now=None):

    if now is None:
        now = datetime.now(timezone.utc)

    stale_seconds = load_config()[
        "data_quality"
    ]["monitoring"]["stale_load_seconds"]

    if type(stale_seconds) is not int or stale_seconds <= 0:
        raise ValueError("Invalid stale load threshold")

    cutoff = now - timedelta(seconds=stale_seconds)

    with get_connection("loader") as connection:

        connection.execute(
            "SET TRANSACTION ISOLATION LEVEL "
            "REPEATABLE READ, READ ONLY"
        )

        latest = connection.execute("""
            SELECT DISTINCT ON (pipeline, source_month)
                   pipeline,
                   source_month,
                   status,
                   started_at_utc,
                   completed_at_utc
            FROM ops.load_audit
            WHERE pipeline IN (
                'historical', 'streaming_availability'
            )
            ORDER BY pipeline, source_month,
                     started_at_utc DESC, run_id DESC
        """).fetchall()

        stale = connection.execute("""
            SELECT COUNT(*)
            FROM ops.load_audit
            WHERE status = 'RUNNING'
              AND started_at_utc < %s
              AND pipeline IN (
                  'historical', 'streaming_availability'
              )
        """, (cutoff,)).fetchone()[0]

        months = connection.execute("""
            SELECT source_month
            FROM analytics.historical_publications
        """).fetchall()

        expected = {
            ("historical", row[0])
            for row in months
        }

        streaming_exists = connection.execute("""
            SELECT EXISTS (
                SELECT 1
                FROM streaming.availability_source
            )
        """).fetchone()[0]

        if streaming_exists:
            expected.add(("streaming_availability", None))

    observed = {
        (row[0], row[1])
        for row in latest
    }

    metrics = {
        "latest_failed_loads": sum(
            row[2] == "FAILED" for row in latest
        ),
        "stale_running_loads": stale,
        "missing_load_audit_scopes": len(
            expected - observed
        ),
        "observed_audit_scopes": len(observed)
    }

    return {
        "observed_at_utc": now.isoformat(),
        "metrics": metrics,
        "latest_loads": [
            {
                "pipeline": pipeline,
                "source_month": month,
                "status": status,
                "started_at_utc": started.isoformat(),
                "completed_at_utc": (
                    completed.isoformat()
                    if completed else None
                )
            }
            for pipeline, month, status, started, completed
            in latest
        ]
    }
