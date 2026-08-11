"""
Gold Layer — Business-Ready Aggregated KPI Tables
Produces multiple purpose-built aggregation tables from Silver data.
"""

import logging
from typing import Dict
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


class GoldLayer:
    """
    Gold Layer Processor.

    Produces the following aggregated tables:
    - service_health_hourly   : per-service error rate, p50/p95/p99 latency per hour
    - error_summary_daily     : daily error breakdown by level, service, region
    - traffic_volume_hourly   : request volume, bytes, unique users per hour per service
    - sla_compliance_daily    : % requests meeting SLA tiers per service per day
    - top_slow_endpoints      : ranking of slowest request paths
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def process(self, silver_df: DataFrame) -> Dict[str, DataFrame]:
        """Generate all Gold tables from Silver DataFrame."""
        silver_df.cache()          # cache Silver since we fan out to multiple aggregations
        logger.info("Silver DataFrame cached for Gold fan-out.")

        tables = {
            "service_health_hourly":  self._service_health_hourly(silver_df),
            "error_summary_daily":    self._error_summary_daily(silver_df),
            "traffic_volume_hourly":  self._traffic_volume_hourly(silver_df),
            "sla_compliance_daily":   self._sla_compliance_daily(silver_df),
            "top_slow_endpoints":     self._top_slow_endpoints(silver_df),
        }

        silver_df.unpersist()
        logger.info(f"Gold: Produced {len(tables)} aggregation tables.")
        return tables

    def _service_health_hourly(self, df: DataFrame) -> DataFrame:
        """
        Per-service, per-hour health metrics.
        Includes error rate and percentile latency (p50, p95, p99).
        """
        return df.groupBy("service_name", "event_date", "event_hour", "region", "environment") \
            .agg(
                F.count("*").alias("total_requests"),
                F.sum(F.col("is_error").cast("int")).alias("error_count"),
                F.round(
                    F.avg(F.col("is_error").cast("int")) * 100, 2
                ).alias("error_rate_pct"),
                F.percentile_approx("response_time_ms", 0.50).alias("p50_latency_ms"),
                F.percentile_approx("response_time_ms", 0.95).alias("p95_latency_ms"),
                F.percentile_approx("response_time_ms", 0.99).alias("p99_latency_ms"),
                F.avg("response_time_ms").alias("avg_latency_ms"),
                F.max("response_time_ms").alias("max_latency_ms"),
                F.countDistinct("user_id").alias("unique_users"),
            ).withColumn("_created_at", F.current_timestamp())

    def _error_summary_daily(self, df: DataFrame) -> DataFrame:
        """
        Daily error breakdown — useful for alerting dashboards.
        """
        return df.filter(F.col("is_error") == True) \
            .groupBy("event_date", "service_name", "log_level", "status_code_family", "region") \
            .agg(
                F.count("*").alias("error_count"),
                F.countDistinct("user_id").alias("affected_users"),
                F.countDistinct("host").alias("affected_hosts"),
                F.max("response_time_ms").alias("max_response_time_ms"),
            ).orderBy("event_date", "error_count", ascending=[True, False]) \
             .withColumn("_created_at", F.current_timestamp())

    def _traffic_volume_hourly(self, df: DataFrame) -> DataFrame:
        """
        Hourly traffic volume — bytes transferred, active users, request volume.
        """
        return df.groupBy("event_date", "event_hour", "service_name", "region") \
            .agg(
                F.count("*").alias("request_count"),
                F.sum("bytes_sent").alias("total_bytes_sent"),
                F.round(F.sum("bytes_sent") / (1024 * 1024), 2).alias("total_mb_sent"),
                F.countDistinct("user_id").alias("unique_users"),
                F.countDistinct("host").alias("unique_hosts"),
            ).withColumn("_created_at", F.current_timestamp())

    def _sla_compliance_daily(self, df: DataFrame) -> DataFrame:
        """
        Daily SLA compliance — % of requests in each latency bucket per service.
        """
        total_per_service = df.groupBy("event_date", "service_name") \
            .agg(F.count("*").alias("total"))

        bucket_counts = df.groupBy("event_date", "service_name", "latency_bucket") \
            .agg(F.count("*").alias("bucket_count"))

        return bucket_counts.join(total_per_service, on=["event_date", "service_name"]) \
            .withColumn(
                "compliance_pct",
                F.round(F.col("bucket_count") / F.col("total") * 100, 2)
            ).withColumn("_created_at", F.current_timestamp())

    def _top_slow_endpoints(self, df: DataFrame) -> DataFrame:
        """
        Rank services/hosts by p95 latency to surface chronic slow endpoints.
        """
        from pyspark.sql.window import Window
        window = Window.orderBy(F.col("p95_latency_ms").desc())

        return df.filter(F.col("response_time_ms").isNotNull()) \
            .groupBy("service_name", "host", "region") \
            .agg(
                F.count("*").alias("request_count"),
                F.percentile_approx("response_time_ms", 0.95).alias("p95_latency_ms"),
                F.percentile_approx("response_time_ms", 0.99).alias("p99_latency_ms"),
                F.avg("response_time_ms").alias("avg_latency_ms"),
                F.sum(F.col("is_slow_request").cast("int")).alias("slow_request_count"),
            ).withColumn("rank", F.rank().over(window)) \
             .filter(F.col("rank") <= 20) \
             .withColumn("_created_at", F.current_timestamp())
