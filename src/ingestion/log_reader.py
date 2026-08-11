"""
Log Ingestion Module — reads raw log files into a Spark DataFrame.
Supports CSV, JSON, and Parquet formats with schema inference fallback.
"""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, IntegerType, LongType
)

logger = logging.getLogger(__name__)

# Enforced schema for structured log ingestion
RAW_LOG_SCHEMA = StructType([
    StructField("timestamp",       StringType(),    nullable=True),
    StructField("log_level",       StringType(),    nullable=True),
    StructField("service_name",    StringType(),    nullable=True),
    StructField("host",            StringType(),    nullable=True),
    StructField("message",         StringType(),    nullable=True),
    StructField("request_id",      StringType(),    nullable=True),
    StructField("user_id",         StringType(),    nullable=True),
    StructField("response_time_ms", IntegerType(),  nullable=True),
    StructField("status_code",     IntegerType(),   nullable=True),
    StructField("bytes_sent",      LongType(),      nullable=True),
    StructField("region",          StringType(),    nullable=True),
    StructField("environment",     StringType(),    nullable=True),
])


class LogReader:
    """Reads raw log data from various file formats into a Spark DataFrame."""

    SUPPORTED_FORMATS = {"csv", "json", "parquet"}

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def read(self, path: str, fmt: str = "csv") -> DataFrame:
        """
        Read raw log data from the given path.

        Args:
            path: File or directory path (local filesystem)
            fmt:  File format — 'csv' | 'json' | 'parquet'

        Returns:
            Raw DataFrame with enforced schema
        """
        if fmt not in self.SUPPORTED_FORMATS:
            raise ValueError(f"Unsupported format '{fmt}'. Use: {self.SUPPORTED_FORMATS}")

        logger.info(f"Reading {fmt.upper()} data from: {path}")

        if fmt == "csv":
            df = (
                self.spark.read
                .option("header", "true")
                .option("inferSchema", "false")
                .option("nullValue", "NULL")
                .option("emptyValue", "")
                .option("mode", "PERMISSIVE")            # don't fail on malformed rows
                .option("columnNameOfCorruptRecord", "_corrupt_record")
                .schema(RAW_LOG_SCHEMA)
                .csv(path)
            )

        elif fmt == "json":
            df = (
                self.spark.read
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", "_corrupt_record")
                .schema(RAW_LOG_SCHEMA)
                .json(path)
            )

        elif fmt == "parquet":
            df = self.spark.read.parquet(path)

        logger.info(f"Schema loaded: {len(df.schema.fields)} columns")
        return df
