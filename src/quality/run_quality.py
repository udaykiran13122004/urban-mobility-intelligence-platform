import argparse
import re

from src.quality.reporting import create_report, write_report
from src.quality.alerts import build_alerts, publish_alerts


SCOPES = (
    "historical",
    "streaming",
    "postgres_historical",
    "postgres_streaming",
    "freshness",
    "pipeline_health"
)


MONTH_SCOPES = {
    "historical",
    "postgres_historical"
}


def collect_scope(scope, month=None):

    if scope == "postgres_historical":

        from src.quality.postgres import collect_postgres_historical

        return collect_postgres_historical(month)

    if scope == "freshness":

        from src.quality.monitoring import collect_freshness

        return collect_freshness()

    if scope == "pipeline_health":

        from src.quality.monitoring import collect_pipeline_health

        return collect_pipeline_health()

    if scope not in (
        "historical", "streaming", "postgres_streaming"
    ):
        raise ValueError("Unsupported quality scope")

    from src.processing.spark_session import get_spark_session

    spark = get_spark_session(f"DataQuality-{scope}")

    try:

        if scope == "historical":

            from src.quality.historical import collect_historical_metrics

            return collect_historical_metrics(spark, month)

        if scope == "streaming":

            from src.quality.streaming import collect_streaming_metrics

            return collect_streaming_metrics(spark)

        from src.quality.postgres_streaming import collect_postgres_streaming

        return collect_postgres_streaming(spark)

    finally:
        spark.stop()


def run_quality(
    scope,
    month=None,
    collector=None,
    report_directory=None,
    alert_directory=None
):

    if collector is None:
        collector = lambda: collect_scope(scope, month)

    report = create_report(
        scope, collector, source_month=month
    )

    path = write_report(report, report_directory)

    alert_path = publish_alerts(
        report, alert_directory
    )

    print("=" * 60)
    print("Quality scope:", scope)
    print("Run ID:", report["run_id"])
    print("Quality status:", report["status"])
    print("Quality report:", path)

    for alert in build_alerts(report):

        print(
            f"[{alert['severity']}]",
            alert["name"]
        )

    if alert_path is not None:
        print("Alert report:", alert_path)

    print("=" * 60)

    return 1 if report["status"] == "FAILED" else 0


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--scope",
        choices=SCOPES,
        required=True
    )

    parser.add_argument("--month")

    args = parser.parse_args()

    if args.scope in MONTH_SCOPES:

        if not args.month or not re.fullmatch(
            r"[0-9]{4}(0[1-9]|1[0-2])",
            args.month
        ):
            parser.error("Valid --month required")

    elif args.month is not None:

        parser.error("--month is not valid for this scope")

    return run_quality(
        args.scope, args.month
    )


if __name__ == "__main__":
    raise SystemExit(main())
