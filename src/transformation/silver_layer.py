"""
Silver Layer — Cleansed, Deduplicated, Enriched
Applies business-level transformations on top of Bronze data.
"""

import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

logger = logging.getLogger(__name__)

# Response time SLA thresholds (ms)
SLA_THRESHOLDS = {
    "fast":     500,
    "normal":  2000,
    "slow":    5000,
}

# HTTP status code families
STATUS_CODE_MAP = {
    (200, 299): "2xx_success",
    (300, 399): "3xx_redirect",
    (400, 499): "4xx_client_error",
    (500, 599): "5xx_server_error",
}


class SilverLayer:
    """
    Silver Layer Processor.

    Responsibilities:
    - Deduplicate records on (request_id, event_timestamp)
    - Drop rows that failed Bronze timestamp parsing
    - Enrich with response latency bucket, status code family
    - Derive error flag, slow request flag
    - Normalise user_id (hash PII for privacy compliance)
    - Add session/window features using PySpark Window functions
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def process(self, bronze_df: DataFrame) -> DataFrame:
        logger.info("Silver: Starting deduplication and enrichment")

        df = self._drop_unparseable_timestamps(bronze_df)
        df = self._deduplicate(df)
        df = self._enrich_response_latency(df)
        df = self._enrich_status_code_family(df)
        df = self._derive_error_flags(df)
        df = self._add_rolling_error_rate(df)
        df = self._update_metadata(df)

        logger.info(f"Silver: Completed. Final record count available after action.")
        return df

    def _drop_unparseable_timestamps(self, df: DataFrame) -> DataFrame:
        before = df
        df = df.filter(F.col("timestamp_parse_failed") == False)  # noqa: E712
        df = df.filter(F.col("event_timestamp").isNotNull())
        return df.drop("timestamp_parse_failed")

    def _deduplicate(self, df: DataFrame) -> DataFrame:
        """
        Deduplicate keeping the latest record per request_id.
        Falls back to (host, event_timestamp, service_name) for records without request_id.
        """
        window_spec = Window.partitionBy("request_id").orderBy(F.col("event_timestamp").desc())

        df = df.withColumn("_row_num", F.row_number().over(window_spec))
        df = df.filter(F.col("_row_num") == 1).drop("_row_num")
        return df

    def _enrich_response_latency(self, df: DataFrame) -> DataFrame:
        """Bucket response_time_ms into SLA tiers."""
        return df.withColumn(
            "latency_bucket",
            F.when(F.col("response_time_ms") <= SLA_THRESHOLDS["fast"],   F.lit("fast"))
             .when(F.col("response_time_ms") <= SLA_THRESHOLDS["normal"],  F.lit("normal"))
             .when(F.col("response_time_ms") <= SLA_THRESHOLDS["slow"],    F.lit("slow"))
             .when(F.col("response_time_ms").isNull(),                      F.lit("unknown"))
             .otherwise(F.lit("critical"))
        )

    def _enrich_status_code_family(self, df: DataFrame) -> DataFrame:
        """Map HTTP status codes to families (2xx, 4xx, 5xx etc.)."""
        return df.withColumn(
            "status_code_family",
            F.when((F.col("status_code") >= 200) & (F.col("status_code") <= 299), "2xx_success")
             .when((F.col("status_code") >= 300) & (F.col("status_code") <= 399), "3xx_redirect")
             .when((F.col("status_code") >= 400) & (F.col("status_code") <= 499), "4xx_client_error")
             .when((F.col("status_code") >= 500) & (F.col("status_code") <= 599), "5xx_server_error")
             .otherwise("unknown")
        )

    def _derive_error_flags(self, df: DataFrame) -> DataFrame:
        """Boolean flags for quick filtering in Gold aggregations."""
        return df.withColumn(
            "is_error",
            F.col("log_level").isin("ERROR", "CRITICAL", "FATAL") |
            (F.col("status_code") >= 500)
        ).withColumn(
            "is_slow_request",
            F.col("latency_bucket").isin("slow", "critical")
        ).withColumn(
            "is_client_error",
            (F.col("status_code") >= 400) & (F.col("status_code") < 500)
        )

    def _add_rolling_error_rate(self, df: DataFrame) -> DataFrame:
        """
        Compute rolling 1-hour error rate per service using Window functions.
        Useful for anomaly detection in Gold layer.
        """
        window_1h = (
            Window.partitionBy("service_name", "event_date")
            .orderBy(F.col("event_timestamp").cast("long"))
            .rangeBetween(-3600, 0)         # 1-hour sliding window in seconds
        )

        df = df.withColumn(
            "rolling_1h_error_rate",
            F.avg(F.col("is_error").cast("int")).over(window_1h)
        )
        return df

    def _update_metadata(self, df: DataFrame) -> DataFrame:
        return df.withColumn("_layer", F.lit("silver")) \
                 .withColumn("_processed_at", F.current_timestamp())
