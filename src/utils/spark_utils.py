"""
Spark Session Factory — local execution configuration.
"""

import os
import sys
from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "LogAnalytics", env: str = "local") -> SparkSession:
    """
    Build and return a SparkSession configured for local execution.

    Args:
        app_name: Spark application name
        env: Execution environment (only 'local' is supported)

    Returns:
        Configured SparkSession
    """
    if env != "local":
        raise ValueError(f"Unsupported environment '{env}'. Only 'local' is supported.")

    # Ensure Spark workers use the same Python interpreter as the driver.
    # This prevents crashes when multiple Python versions are installed.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")           # optimised for local dev
        .config("spark.sql.adaptive.enabled", "true")          # Adaptive Query Execution
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark
