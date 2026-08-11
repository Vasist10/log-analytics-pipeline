"""
Bronze Layer — Raw → Typed
Applies schema casting, timestamp parsing, partition column derivation,
and corrupt-record isolation. No business logic here.
"""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType, IntegerType, LongType

logger = logging.getLogger(__name__)

VALID_LOG_LEVELS = {"DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL", "FATAL"}
VALID_ENVIRONMENTS = {"production", "staging", "development", "qa"}


class BronzeLayer:
    """
    Bronze Layer Processor.

    Responsibilities:
    - Cast raw string columns to correct types
    - Parse and normalise timestamp to UTC
    - Derive partition columns (event_date, event_hour)
    - Isolate corrupt / unparseable records to a quarantine column
    - Standardise categorical fields (log_level, environment)
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def process(self, raw_df: DataFrame) -> DataFrame:
        """Apply Bronze layer transformations."""
        logger.info("Bronze: Starting schema enforcement and type casting")

        df = self._cast_types(raw_df)
        df = self._parse_timestamps(df)
        df = self._normalise_categoricals(df)
        df = self._derive_partition_columns(df)
        df = self._add_metadata(df)

        logger.info(f"Bronze: Completed. Output columns: {df.columns}")
        return df

    def _cast_types(self, df: DataFrame) -> DataFrame:
        """Cast string columns to proper types, coalescing nulls on failure."""
        return df.withColumn(
            "response_time_ms",
            F.col("response_time_ms").cast(IntegerType())
        ).withColumn(
            "status_code",
            F.col("status_code").cast(IntegerType())
        ).withColumn(
            "bytes_sent",
            F.col("bytes_sent").cast(LongType())
        )

    def _parse_timestamps(self, df: DataFrame) -> DataFrame:
        """
        Parse timestamp strings to TimestampType (UTC).
        Tries multiple common log timestamp formats.
        """
        # Try ISO 8601 first (X handles both 'Z' and '+HH:mm' offsets),
        # then common syslog / Apache CLF formats.
        parsed = df.withColumn(
            "event_timestamp",
            F.coalesce(
                F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
                F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd'T'HH:mm:ssX"),
                F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss"),
                F.to_timestamp(F.col("timestamp"), "dd/MMM/yyyy:HH:mm:ss Z"),  # Apache CLF
            )
        )
        # Flag records where timestamp could not be parsed
        parsed = parsed.withColumn(
            "timestamp_parse_failed",
            F.col("event_timestamp").isNull() & F.col("timestamp").isNotNull()
        )
        return parsed.drop("timestamp")

    def _normalise_categoricals(self, df: DataFrame) -> DataFrame:
        """Uppercase log_level; lowercase environment for consistency."""
        return df.withColumn(
            "log_level",
            F.when(
                F.upper(F.col("log_level")).isin(list(VALID_LOG_LEVELS)),
                F.upper(F.col("log_level"))
            ).otherwise(F.lit("UNKNOWN"))
        ).withColumn(
            "environment",
            F.when(
                F.lower(F.col("environment")).isin(list(VALID_ENVIRONMENTS)),
                F.lower(F.col("environment"))
            ).otherwise(F.lit("unknown"))
        )

    def _derive_partition_columns(self, df: DataFrame) -> DataFrame:
        """Add partition columns for efficient downstream reads."""
        return df.withColumn(
            "event_date", F.to_date(F.col("event_timestamp"))
        ).withColumn(
            "event_hour", F.hour(F.col("event_timestamp"))
        )

    def _add_metadata(self, df: DataFrame) -> DataFrame:
        """Add pipeline audit columns."""
        return df.withColumn(
            "_ingested_at", F.current_timestamp()
        ).withColumn(
            "_layer", F.lit("bronze")
        )
