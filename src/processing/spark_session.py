import os
import sys
import logging

from pyspark.sql import SparkSession

from src.settings import load_config, get_data_root


logger = logging.getLogger(__name__)


def get_spark_session(app_name=None):
    """Create a configuration-driven local Spark session."""

    config = load_config()["spark"]

    temp_dir = get_data_root() / config["local_dir"]
    temp_dir.mkdir(parents=True, exist_ok=True)

    # Configure the local runtime before JVM initialization.
    os.environ.setdefault(
        "SPARK_LOCAL_IP", "127.0.0.1"
    )

    os.environ.setdefault(
        "PYSPARK_PYTHON", sys.executable
    )

    os.environ.setdefault(
        "PYSPARK_SUBMIT_ARGS",
        f"--driver-memory {config['driver_memory']} pyspark-shell"
    )

    spark = (
        SparkSession.builder
        .appName(app_name or config["app_name"])
        .master(config["master"])
        .config(
            "spark.default.parallelism",
            str(config["default_parallelism"])
        )
        .config(
            "spark.sql.shuffle.partitions",
            str(config["shuffle_partitions"])
        )
        .config(
            "spark.sql.adaptive.enabled",
            str(config["adaptive_enabled"]).lower()
        )
        .config(
            "spark.sql.session.timeZone",
            config["session_timezone"]
        )
        .config(
            "spark.local.dir", str(temp_dir)
        )
        .config(
            "spark.ui.enabled",
            str(config["ui_enabled"]).lower()
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(
        config["log_level"]
    )

    logger.info("Spark version: %s", spark.version)
    logger.info("Spark master: %s", spark.sparkContext.master)
    logger.info("Spark temporary directory: %s", temp_dir)

    return spark
