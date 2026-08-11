"""
Log Analytics ETL Pipeline - Main Orchestrator
Local PySpark-based multi-layer (Bronze/Silver/Gold) pipeline
for application log analytics.
"""

import logging
import sys
from datetime import datetime
from pyspark.sql import SparkSession

from ingestion.log_reader import LogReader
from transformation.bronze_layer import BronzeLayer
from transformation.silver_layer import SilverLayer
from transformation.gold_layer import GoldLayer
from quality.dq_framework import DataQualityFramework
from utils.spark_utils import get_spark_session
from utils.metrics_writer import MetricsWriter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger("LogAnalyticsPipeline")


def run_pipeline(input_path: str, output_path: str, env: str = "local") -> dict:
    """
    Execute the full ETL pipeline: Raw → Bronze → Silver → Gold.

    Args:
        input_path: Path to raw log files (CSV / JSON / Parquet)
        output_path: Base path for processed output layers
        env: Execution environment (only 'local' is supported)

    Returns:
        Pipeline run metrics dictionary
    """
    run_id = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    logger.info(f"=== Pipeline Run Started | run_id={run_id} | env={env} ===")

    spark = get_spark_session(app_name=f"LogAnalytics_{run_id}", env=env)
    metrics_writer = MetricsWriter(output_path=output_path, run_id=run_id)
    dq = DataQualityFramework(spark=spark)

    pipeline_metrics = {
        "run_id": run_id,
        "env": env,
        "layers": {}
    }

    try:
        # ── INGESTION ──────────────────────────────────────────────────────────
        logger.info("Phase 1: Ingesting raw log data")
        reader = LogReader(spark=spark)
        raw_df = reader.read(input_path)
        raw_count = raw_df.count()
        logger.info(f"  Ingested {raw_count:,} raw records")

        # ── BRONZE LAYER (Raw → Typed, Partitioned) ───────────────────────────
        logger.info("Phase 2: Bronze layer — schema enforcement & partitioning")
        bronze = BronzeLayer(spark=spark)
        bronze_df = bronze.process(raw_df)
        bronze_path = f"{output_path}/bronze"
        bronze_df.write.mode("overwrite").partitionBy("event_date", "log_level") \
            .parquet(bronze_path)
        bronze_count = bronze_df.count()

        # DQ check on Bronze
        bronze_dq = dq.run_checks(bronze_df, layer="bronze")
        pipeline_metrics["layers"]["bronze"] = {
            "record_count": bronze_count,
            "dq_score": bronze_dq["overall_score"],
            "dq_checks": bronze_dq["checks"]
        }

        if bronze_dq["overall_score"] < 0.80:
            raise ValueError(
                f"Bronze DQ score {bronze_dq['overall_score']:.2%} below threshold 80%. Aborting."
            )

        # ── SILVER LAYER (Deduplication, Enrichment, Normalisation) ──────────
        logger.info("Phase 3: Silver layer — cleansing & enrichment")
        silver = SilverLayer(spark=spark)
        silver_df = silver.process(bronze_df)
        silver_path = f"{output_path}/silver"
        silver_df.write.mode("overwrite").partitionBy("event_date", "service_name") \
            .parquet(silver_path)
        silver_count = silver_df.count()

        silver_dq = dq.run_checks(silver_df, layer="silver")
        pipeline_metrics["layers"]["silver"] = {
            "record_count": silver_count,
            "duplicates_removed": bronze_count - silver_count,
            "dq_score": silver_dq["overall_score"],
            "dq_checks": silver_dq["checks"]
        }

        # ── GOLD LAYER (Aggregated KPIs, Business-Ready) ─────────────────────
        logger.info("Phase 4: Gold layer — KPI aggregation")
        gold = GoldLayer(spark=spark)
        gold_tables = gold.process(silver_df)

        for table_name, gold_df in gold_tables.items():
            gold_path = f"{output_path}/gold/{table_name}"
            gold_df.write.mode("overwrite").parquet(gold_path)
            logger.info(f"  Written Gold table: {table_name} ({gold_df.count():,} rows)")

        pipeline_metrics["layers"]["gold"] = {
            "tables_written": list(gold_tables.keys())
        }

        # ── METRICS ───────────────────────────────────────────────────────────
        pipeline_metrics["status"] = "SUCCESS"
        pipeline_metrics["raw_record_count"] = raw_count
        logger.info(f"=== Pipeline Completed Successfully | run_id={run_id} ===")

    except Exception as exc:
        pipeline_metrics["status"] = "FAILED"
        pipeline_metrics["error"] = str(exc)
        logger.error(f"Pipeline FAILED: {exc}", exc_info=True)
        raise

    finally:
        metrics_writer.write(pipeline_metrics)
        spark.stop()

    return pipeline_metrics


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Log Analytics ETL Pipeline")
    parser.add_argument("--input", required=True, help="Path to raw log data")
    parser.add_argument("--output", required=True, help="Base output path")
    parser.add_argument("--env", default="local", choices=["local"])
    args = parser.parse_args()

    metrics = run_pipeline(
        input_path=args.input,
        output_path=args.output,
        env=args.env
    )
    print(f"\nFinal Status: {metrics['status']}")
