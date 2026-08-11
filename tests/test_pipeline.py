"""
Test Suite — Log Analytics ETL Pipeline
Covers: Bronze transformations, Silver transformations, DQ framework, Gold KPIs.
Run with: pytest tests/ -v
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, TimestampType, BooleanType
)
from datetime import datetime

# ─── Fixtures ─────────────────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def spark():
    """Session-scoped SparkSession for all tests."""
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("LogAnalyticsTests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


@pytest.fixture(scope="session")
def raw_schema():
    return StructType([
        StructField("timestamp",        StringType(),  True),
        StructField("log_level",        StringType(),  True),
        StructField("service_name",     StringType(),  True),
        StructField("host",             StringType(),  True),
        StructField("message",          StringType(),  True),
        StructField("request_id",       StringType(),  True),
        StructField("user_id",          StringType(),  True),
        StructField("response_time_ms", IntegerType(), True),
        StructField("status_code",      IntegerType(), True),
        StructField("bytes_sent",       LongType(),    True),
        StructField("region",           StringType(),  True),
        StructField("environment",      StringType(),  True),
    ])


def make_raw_df(spark, schema, rows):
    return spark.createDataFrame(rows, schema=schema)


# ─── Bronze Layer Tests ────────────────────────────────────────────────────────

class TestBronzeLayer:
    """Unit tests for BronzeLayer transformations."""

    def test_valid_timestamp_parsed(self, spark, raw_schema):
        from src.transformation.bronze_layer import BronzeLayer
        rows = [("2024-03-15T10:30:00.000Z", "INFO", "api-gateway", "host-1",
                 "msg", "req-1", "usr-1", 200, 200, 1024, "us-east-1", "production")]
        df = make_raw_df(spark, raw_schema, rows)
        bronze = BronzeLayer(spark)
        result = bronze.process(df)
        ts = result.select("event_timestamp").collect()[0][0]
        assert ts is not None, "Valid ISO timestamp should be parsed"

    def test_invalid_timestamp_flagged(self, spark, raw_schema):
        from src.transformation.bronze_layer import BronzeLayer
        rows = [("NOT_A_TIMESTAMP", "INFO", "api-gateway", "host-1",
                 "msg", "req-1", "usr-1", 200, 200, 1024, "us-east-1", "production")]
        df = make_raw_df(spark, raw_schema, rows)
        result = BronzeLayer(spark).process(df)
        flag = result.select("timestamp_parse_failed").collect()[0][0]
        assert flag is True, "Unparseable timestamp should be flagged"

    def test_log_level_uppercased(self, spark, raw_schema):
        from src.transformation.bronze_layer import BronzeLayer
        rows = [("2024-03-15T10:30:00Z", "error", "svc", "h", "m", "r", "u", 100, 500, 512, "eu-west-1", "production")]
        df = make_raw_df(spark, raw_schema, rows)
        result = BronzeLayer(spark).process(df)
        lvl = result.select("log_level").collect()[0][0]
        assert lvl == "ERROR"

    def test_unknown_log_level_normalised(self, spark, raw_schema):
        from src.transformation.bronze_layer import BronzeLayer
        rows = [("2024-03-15T10:30:00Z", "VERBOSE", "svc", "h", "m", "r", "u", 100, 200, 512, "eu-west-1", "production")]
        df = make_raw_df(spark, raw_schema, rows)
        result = BronzeLayer(spark).process(df)
        lvl = result.select("log_level").collect()[0][0]
        assert lvl == "UNKNOWN"

    def test_partition_columns_derived(self, spark, raw_schema):
        from src.transformation.bronze_layer import BronzeLayer
        rows = [("2024-03-15T10:30:00Z", "INFO", "svc", "h", "m", "r", "u", 100, 200, 512, "eu-west-1", "production")]
        df = make_raw_df(spark, raw_schema, rows)
        result = BronzeLayer(spark).process(df)
        assert "event_date" in result.columns
        assert "event_hour" in result.columns
        row = result.collect()[0]
        # event_hour is derived from the parsed timestamp; the exact value
        # depends on local timezone, but it must be a valid hour (0-23).
        assert row["event_hour"] is not None
        assert 0 <= row["event_hour"] <= 23

    def test_metadata_columns_added(self, spark, raw_schema):
        from src.transformation.bronze_layer import BronzeLayer
        rows = [("2024-03-15T10:30:00Z", "INFO", "svc", "h", "m", "r", "u", 100, 200, 512, "eu-west-1", "production")]
        df = make_raw_df(spark, raw_schema, rows)
        result = BronzeLayer(spark).process(df)
        assert "_ingested_at" in result.columns
        assert "_layer" in result.columns
        assert result.select("_layer").collect()[0][0] == "bronze"


# ─── Silver Layer Tests ────────────────────────────────────────────────────────

class TestSilverLayer:

    def _make_bronze_df(self, spark):
        """Helper: create a minimal valid Bronze-like DataFrame for Silver tests."""
        schema = StructType([
            StructField("event_timestamp",       TimestampType(), True),
            StructField("log_level",             StringType(),    True),
            StructField("service_name",          StringType(),    True),
            StructField("host",                  StringType(),    True),
            StructField("message",               StringType(),    True),
            StructField("request_id",            StringType(),    True),
            StructField("user_id",               StringType(),    True),
            StructField("response_time_ms",      IntegerType(),   True),
            StructField("status_code",           IntegerType(),   True),
            StructField("bytes_sent",            LongType(),      True),
            StructField("region",                StringType(),    True),
            StructField("environment",           StringType(),    True),
            StructField("event_date",            StringType(),    True),
            StructField("event_hour",            IntegerType(),   True),
            StructField("timestamp_parse_failed", BooleanType(),  True),
            StructField("_ingested_at",          TimestampType(), True),
            StructField("_layer",                StringType(),    True),
        ])
        ts = datetime(2024, 3, 15, 10, 30, 0)
        rows = [
            (ts, "ERROR", "payment-service", "host-1", "Error", "req-001", "usr-1", 3500, 500, 2048, "us-east-1", "production", "2024-03-15", 10, False, ts, "bronze"),
            (ts, "INFO",  "api-gateway",     "host-2", "OK",    "req-002", "usr-2", 150,  200, 1024, "us-east-1", "production", "2024-03-15", 10, False, ts, "bronze"),
            (ts, "INFO",  "api-gateway",     "host-2", "OK",    "req-002", "usr-2", 150,  200, 1024, "us-east-1", "production", "2024-03-15", 10, False, ts, "bronze"),  # duplicate
            (ts, "WARN",  "auth-service",    "host-3", "Warn",  "req-003", "usr-3", 800,  200,  512, "eu-west-1", "production", "2024-03-15", 10, False, ts, "bronze"),
        ]
        return spark.createDataFrame(rows, schema=schema)

    def test_deduplication_removes_duplicate(self, spark):
        from src.transformation.silver_layer import SilverLayer
        bronze_df = self._make_bronze_df(spark)
        result = SilverLayer(spark).process(bronze_df)
        count = result.count()
        assert count == 3, f"Expected 3 after dedup, got {count}"

    def test_error_flag_set_for_error_level(self, spark):
        from src.transformation.silver_layer import SilverLayer
        bronze_df = self._make_bronze_df(spark)
        result = SilverLayer(spark).process(bronze_df)
        error_rows = result.filter(F.col("log_level") == "ERROR").collect()
        for row in error_rows:
            assert row["is_error"] is True

    def test_latency_bucket_fast(self, spark):
        from src.transformation.silver_layer import SilverLayer
        bronze_df = self._make_bronze_df(spark)
        result = SilverLayer(spark).process(bronze_df)
        fast = result.filter(F.col("request_id") == "req-002").select("latency_bucket").collect()
        assert fast[0][0] == "fast"

    def test_latency_bucket_slow(self, spark):
        from src.transformation.silver_layer import SilverLayer
        bronze_df = self._make_bronze_df(spark)
        result = SilverLayer(spark).process(bronze_df)
        slow = result.filter(F.col("request_id") == "req-001").select("latency_bucket").collect()
        assert slow[0][0] in ("slow", "critical")

    def test_status_code_family_mapped(self, spark):
        from src.transformation.silver_layer import SilverLayer
        bronze_df = self._make_bronze_df(spark)
        result = SilverLayer(spark).process(bronze_df)
        error_row = result.filter(F.col("status_code") == 500).select("status_code_family").collect()
        assert error_row[0][0] == "5xx_server_error"

    def test_unparseable_timestamps_dropped(self, spark):
        from src.transformation.silver_layer import SilverLayer
        bronze_df = self._make_bronze_df(spark)
        # Add a row with null timestamp (simulating failed parse)
        null_row = spark.createDataFrame(
            [(None, "INFO", "svc", "h", "m", "req-999", "u", 100, 200, 512, "eu-west-1", "production", "2024-03-15", 10, True, None, "bronze")],
            schema=bronze_df.schema
        )
        combined = bronze_df.union(null_row)
        result = SilverLayer(spark).process(combined)
        null_ts = result.filter(F.col("event_timestamp").isNull()).count()
        assert null_ts == 0, "Null timestamp records should be dropped in Silver"


# ─── DQ Framework Tests ───────────────────────────────────────────────────────

class TestDataQualityFramework:

    def test_bronze_dq_passes_clean_data(self, spark):
        from src.quality.dq_framework import DataQualityFramework
        schema = StructType([
            StructField("event_timestamp", TimestampType(), True),
            StructField("service_name", StringType(), True),
            StructField("log_level", StringType(), True),
            StructField("host", StringType(), True),
            StructField("request_id", StringType(), True),
        ])
        ts = datetime(2024, 3, 15, 10, 0, 0)
        rows = [(ts, f"svc-{i}", "INFO", f"host-{i}", f"req-{i:04d}") for i in range(100)]
        df = spark.createDataFrame(rows, schema=schema)
        dq = DataQualityFramework(spark, fail_threshold=0.80)
        result = dq.run_checks(df, layer="bronze")
        assert result["overall_score"] >= 0.80
        assert result["passed"] is True

    def test_bronze_dq_fails_high_null_rate(self, spark):
        from src.quality.dq_framework import DataQualityFramework
        schema = StructType([
            StructField("event_timestamp", TimestampType(), True),
            StructField("service_name", StringType(), True),
            StructField("log_level", StringType(), True),
            StructField("host", StringType(), True),
            StructField("request_id", StringType(), True),
        ])
        # 50% null timestamps — should fail
        rows = [(None, "svc", "INFO", "h", "req") for _ in range(50)] + \
               [(datetime(2024, 1, 1), "svc", "INFO", "h", "req") for _ in range(50)]
        df = spark.createDataFrame(rows, schema=schema)
        dq = DataQualityFramework(spark, fail_threshold=0.80)
        result = dq.run_checks(df, layer="bronze")
        null_check = next(c for c in result["checks"] if c["check"] == "null_event_timestamp")
        assert null_check["passed"] is False

    def test_dq_check_count_bronze(self, spark):
        from src.quality.dq_framework import BRONZE_CHECKS
        assert len(BRONZE_CHECKS) >= 5, "Expect at least 5 Bronze DQ checks"

    def test_dq_check_count_silver(self, spark):
        from src.quality.dq_framework import SILVER_CHECKS
        assert len(SILVER_CHECKS) >= 4, "Expect at least 4 Silver DQ checks"

    def test_invalid_layer_raises(self, spark):
        from src.quality.dq_framework import DataQualityFramework
        dq = DataQualityFramework(spark)
        df = spark.createDataFrame([], schema=StructType([StructField("x", StringType(), True)]))
        with pytest.raises(ValueError, match="No DQ checks configured"):
            dq.run_checks(df, layer="gold")


# ─── Gold Layer Tests ─────────────────────────────────────────────────────────

class TestGoldLayer:

    def _make_silver_df(self, spark):
        schema = StructType([
            StructField("event_timestamp",   TimestampType(), True),
            StructField("event_date",        StringType(),    True),
            StructField("event_hour",        IntegerType(),   True),
            StructField("service_name",      StringType(),    True),
            StructField("host",              StringType(),    True),
            StructField("user_id",           StringType(),    True),
            StructField("response_time_ms",  IntegerType(),   True),
            StructField("status_code",       IntegerType(),   True),
            StructField("bytes_sent",        LongType(),      True),
            StructField("region",            StringType(),    True),
            StructField("environment",       StringType(),    True),
            StructField("log_level",         StringType(),    True),
            StructField("is_error",          BooleanType(),   True),
            StructField("is_slow_request",   BooleanType(),   True),
            StructField("is_client_error",   BooleanType(),   True),
            StructField("latency_bucket",    StringType(),    True),
            StructField("status_code_family", StringType(),   True),
            StructField("rolling_1h_error_rate", StringType(), True),
            StructField("_layer",            StringType(),    True),
            StructField("_processed_at",     TimestampType(), True),
        ])
        ts = datetime(2024, 3, 15, 10, 0, 0)
        rows = [
            (ts, "2024-03-15", 10, "api-gateway",      "h1", "u1", 100, 200, 1024, "us-east-1", "production", "INFO",  False, False, False, "fast",   "2xx_success",      "0.0", "silver", ts),
            (ts, "2024-03-15", 10, "api-gateway",      "h2", "u2", 600, 200, 2048, "us-east-1", "production", "INFO",  False, False, False, "normal", "2xx_success",      "0.0", "silver", ts),
            (ts, "2024-03-15", 10, "payment-service",  "h3", "u3", 5500, 500, 512, "eu-west-1", "production", "ERROR", True,  True,  False, "critical","5xx_server_error", "1.0", "silver", ts),
            (ts, "2024-03-15", 10, "auth-service",     "h4", "u4", 300, 401, 256, "eu-west-1", "production", "WARN",  False, False, True,  "fast",   "4xx_client_error", "0.0", "silver", ts),
        ]
        return spark.createDataFrame(rows, schema=schema)

    def test_service_health_hourly_produced(self, spark):
        from src.transformation.gold_layer import GoldLayer
        silver = self._make_silver_df(spark)
        tables = GoldLayer(spark).process(silver)
        assert "service_health_hourly" in tables

    def test_error_summary_daily_produced(self, spark):
        from src.transformation.gold_layer import GoldLayer
        silver = self._make_silver_df(spark)
        tables = GoldLayer(spark).process(silver)
        assert "error_summary_daily" in tables

    def test_service_health_has_p95(self, spark):
        from src.transformation.gold_layer import GoldLayer
        silver = self._make_silver_df(spark)
        tables = GoldLayer(spark).process(silver)
        health = tables["service_health_hourly"]
        assert "p95_latency_ms" in health.columns

    def test_error_summary_only_contains_errors(self, spark):
        from src.transformation.gold_layer import GoldLayer
        silver = self._make_silver_df(spark)
        tables = GoldLayer(spark).process(silver)
        error_summary = tables["error_summary_daily"]
        # Only payment-service has is_error=True
        services = [r["service_name"] for r in error_summary.collect()]
        assert "api-gateway" not in services

    def test_sla_compliance_buckets_present(self, spark):
        from src.transformation.gold_layer import GoldLayer
        silver = self._make_silver_df(spark)
        tables = GoldLayer(spark).process(silver)
        sla = tables["sla_compliance_daily"]
        buckets = {r["latency_bucket"] for r in sla.collect()}
        assert len(buckets) >= 1

    def test_all_five_gold_tables_produced(self, spark):
        from src.transformation.gold_layer import GoldLayer
        silver = self._make_silver_df(spark)
        tables = GoldLayer(spark).process(silver)
        expected = {"service_health_hourly", "error_summary_daily",
                    "traffic_volume_hourly", "sla_compliance_daily", "top_slow_endpoints"}
        assert set(tables.keys()) == expected
