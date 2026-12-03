"""Spark session with Delta Lake, configured from config/spark.yml."""

import logging
import os
import sys
import time

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from common.settings import data_dir, load_config

log = logging.getLogger(__name__)


def get_spark(
    app_name: str, profile: str | None = None, extra_conf: dict[str, str] | None = None
) -> SparkSession:
    profile = profile or os.environ.get("SPARK_PROFILE", "small")
    # Python workers must run the same interpreter as the driver, not whatever
    # `python3` is first on PATH (on macOS that is the system 3.9).
    os.environ["PYSPARK_PYTHON"] = sys.executable
    # PySpark converts timestamps to Python datetimes in the process's local zone.
    # Pinning the process to UTC makes collected timestamps match the session zone.
    os.environ["TZ"] = "UTC"
    time.tzset()
    cfg = load_config("spark")
    settings = cfg["profiles"][profile]
    conf = {**cfg["common"], **settings.get("conf", {}), **(extra_conf or {})}

    builder = (
        SparkSession.builder.master(settings["master"])
        .appName(app_name)
        # In local mode the driver is the only executor, so this is the whole heap.
        .config("spark.driver.memory", settings["driver_memory"])
        # Keep Spark's default catalog folder inside the lake, not in the working directory.
        .config("spark.sql.warehouse.dir", str(data_dir() / "_spark_warehouse"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )
    for key, value in conf.items():
        builder = builder.config(key, os.path.expandvars(str(value)))

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    log.info("Spark %s, profile %s", spark.version, profile)
    return spark
