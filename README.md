# log-analytics-etl-pipeline

A local PySpark ETL pipeline for processing application log data using a Medallion (Bronze/Silver/Gold) architecture — the same layered approach used in production data lakehouses.

Written in Python with PySpark. No cloud account needed, runs entirely on your machine.

This is a portfolio project. I built it to learn about distributed data processing, data quality frameworks, window functions, and how real ETL pipelines are structured.

---

## Architecture

![Pipeline architecture](arch.png)

---

## What is a Medallion architecture

Most analytics pipelines dump raw data directly into a table and query it. This gets messy fast — bad rows, duplicate events, inconsistent formats all end up mixed with your business metrics.

Medallion works differently. Raw data lands in Bronze exactly as-is, with type casting and audit columns added. Silver cleans it — deduplication, null handling, enrichment. Gold aggregates it into purpose-built tables that answer specific business questions.

Each layer has its own data quality checks. If Bronze DQ score drops below 80%, the pipeline aborts before bad data can contaminate Silver and Gold.

The result: clean separation between raw ingestion, cleansing logic, and business aggregations. You can reprocess any layer independently without touching the others.

---

## Data Quality Framework

Each layer runs a set of weighted checks. The pipeline aborts if a `critical` check fails or the weighted score drops below 80%.

### Bronze checks (6)
| Check | Threshold | Weight | Critical |
|---|---|---|---|
| null_event_timestamp | 99% | 2.0 | ✓ |
| null_service_name | 98% | 1.5 | |
| null_log_level | 97% | 1.0 | |
| null_host | 95% | 1.0 | |
| valid_log_level | 95% | 1.0 | |
| null_request_id | 90% | 0.8 | |

### Silver checks (5)
| Check | Threshold | Weight | Critical |
|---|---|---|---|
| null_event_timestamp | 100% | 2.0 | ✓ |
| null_service_name | 99% | 1.5 | |
| valid_status_code | 95% | 1.0 | |
| valid_response_time | 95% | 1.0 | |
| valid_bytes_sent | 97% | 0.8 | |

---

## Gold tables

| Table | Description |
|---|---|
| `service_health_hourly` | error rate + p50/p95/p99 latency per service per hour |
| `error_summary_daily` | error breakdown by log level, status code family, region |
| `traffic_volume_hourly` | request count, bytes transferred, unique users |
| `sla_compliance_daily` | % of requests in each latency bucket per service |
| `top_slow_endpoints` | services ranked by p95 latency |

---

## System overview

The pipeline is a straightforward sequential orchestrator — no scheduler, no DAG framework.

```
pipeline.py
├── LogReader       reads CSV/JSON/Parquet into a DataFrame with enforced schema
├── BronzeLayer     casts types, parses timestamps (4 format patterns), derives partition cols
├── DQ Framework    runs 6 weighted checks, aborts on critical failure
├── SilverLayer     deduplicates via Window row_number(), enriches, computes rolling error rate
├── DQ Framework    runs 5 weighted checks
├── GoldLayer       fans out to 5 aggregation tables, caches Silver for efficiency
└── MetricsWriter   writes a JSON run metrics file per execution
```

Deduplication uses `row_number()` over a Window partitioned by `request_id`, ordered by `event_timestamp` descending — keeps the latest record per request, handles duplicates introduced at ingestion.

Rolling 1-hour error rate is computed with `avg()` over a `rangeBetween(-3600, 0)` window ordered by epoch seconds — a sliding window, not a tumbling one.

---

## How to run

### Prerequisites

PySpark runs on the JVM so Java must be installed first.

Install Java 17:
- Windows: [Adoptium Temurin 17](https://adoptium.net/temurin/releases/?version=17) — tick "Set JAVA_HOME" during setup
- macOS: `brew install --cask temurin@17`
- Linux: `sudo apt install openjdk-17-jdk`

Python 3.11 or 3.12 is required. PySpark 3.5.x does not support Python 3.13+.

### Install dependencies

```bash
pip install -r requirements.txt
```

### Generate sample data

```bash
python data/generate_sample_data.py
# → data/raw/sample_logs.csv  (10,000 rows)
```

### Run the pipeline

```bash
python src/pipeline.py \
  --input data/raw/sample_logs.csv \
  --output data/processed \
  --env local
```

### Run tests

```bash
pytest tests/ -v
# 23 tests across Bronze, Silver, Gold, DQ layers
```

### Inspect outputs

```
data/processed/
├── bronze/                    partitioned by event_date / log_level
├── silver/                    partitioned by event_date / service_name
├── gold/
│   ├── service_health_hourly/
│   ├── error_summary_daily/
│   ├── traffic_volume_hourly/
│   ├── sla_compliance_daily/
│   └── top_slow_endpoints/
└── _pipeline_metrics/         JSON run metrics per execution
```

---

## Project structure

```
log-analytics-etl-pipeline/
├── src/
│   ├── pipeline.py                   main orchestrator
│   ├── ingestion/
│   │   └── log_reader.py             CSV / JSON / Parquet reader with schema enforcement
│   ├── transformation/
│   │   ├── bronze_layer.py           type casting, timestamp parsing, partition derivation
│   │   ├── silver_layer.py           deduplication, enrichment, window functions
│   │   └── gold_layer.py             5 KPI aggregation tables
│   ├── quality/
│   │   └── dq_framework.py           configurable DQ engine, weighted scoring, critical gates
│   └── utils/
│       ├── spark_utils.py            local SparkSession factory
│       └── metrics_writer.py         JSON run metrics
├── tests/
│   ├── conftest.py                   pytest session config (pins PYSPARK_PYTHON)
│   └── test_pipeline.py              23 unit tests
├── data/
│   └── generate_sample_data.py       synthetic 10K-row log generator
├── dashboard/
│   └── pipeline_dashboard.html       pipeline monitoring dashboard
├── requirements.txt
└── README.md
```

---

## Tech stack

- PySpark 3.5 — distributed transformation engine running in local mode
- Python 3.11 — modular codebase
- pytest — 23-test unit suite
- Parquet — columnar output with partition pruning
