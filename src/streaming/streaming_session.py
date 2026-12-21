import os
import sys
import shlex

from pyspark import SparkContext

from src.settings import load_config, get_data_root
from src.processing.spark_session import get_spark_session


def get_streaming_session(app_name=None):
    """Initialize a local Spark runtime with Kafka dependencies."""

    if SparkContext._gateway is not None:
        raise RuntimeError(
            "Streaming runtime requires a fresh Python process"
        )

    config = load_config()

    settings = config["spark_streaming"]
    spark_settings = config["spark"]

    ivy_directory = (
        get_data_root() / settings["ivy_directory"]
    )

    ivy_directory.mkdir(parents=True, exist_ok=True)

    os.environ["SPARK_LOCAL_IP"] = (
        settings["driver_host"]
    )

    os.environ["SPARK_LOCAL_HOSTNAME"] = (
        settings["local_hostname"]
    )

    os.environ["PYSPARK_PYTHON"] = sys.executable

    arguments = [
        "--driver-memory",
        spark_settings["driver_memory"],

        "--packages",
        settings["connector_package"],

        "--conf",
        f"spark.jars.ivy={ivy_directory}",

        "--conf",
        f"spark.driver.host={settings['driver_host']}",

        "--conf",
        (
            "spark.driver.bindAddress="
            f"{settings['driver_bind_address']}"
        ),

        "--repositories",
        settings["maven_repository"],

        "pyspark-shell"
    ]

    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        shlex.join(arguments)
    )

    spark = get_spark_session(
        app_name or "UrbanMobilityStructuredStreaming"
    )

    spark.conf.set(
        "spark.sql.adaptive.enabled",
        "false"
    )

    return spark
