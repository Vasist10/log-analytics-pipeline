"""
Sample Data Generator
Generates realistic synthetic log data for local pipeline testing.
Produces ~10,000 rows covering multiple services, regions, and error scenarios.
"""

import csv
import random
import os
from datetime import datetime, timedelta

SERVICES = [
    "api-gateway", "auth-service", "user-service",
    "payment-service", "inventory-service", "notification-service",
    "search-service", "recommendation-engine", "data-ingestion-worker"
]
LOG_LEVELS = ["DEBUG", "INFO", "INFO", "INFO", "WARN", "ERROR", "ERROR", "CRITICAL"]
HOSTS = [f"ip-10-0-{random.randint(0,3)}-{i}" for i in range(1, 21)]
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"]
ENVIRONMENTS = ["production", "production", "production", "staging", "development"]
STATUS_CODES = [200, 200, 200, 201, 204, 301, 304, 400, 401, 403, 404, 429, 500, 502, 503]


def random_timestamp(start: datetime, end: datetime) -> str:
    delta = end - start
    offset = timedelta(seconds=random.randint(0, int(delta.total_seconds())))
    ts = start + offset
    return ts.strftime("%Y-%m-%dT%H:%M:%S.000Z")


def generate_log_row(start: datetime, end: datetime) -> dict:
    level = random.choice(LOG_LEVELS)
    svc = random.choice(SERVICES)
    status = random.choice(STATUS_CODES)

    # Correlate error level with bad status codes
    if level in ("ERROR", "CRITICAL"):
        status = random.choice([500, 502, 503, 504])

    return {
        "timestamp":       random_timestamp(start, end),
        "log_level":       level,
        "service_name":    svc,
        "host":            random.choice(HOSTS),
        "message":         f"[{level}] {svc}: Request processed with status {status}",
        "request_id":      f"req-{random.randint(100000, 999999):06d}" if random.random() > 0.02 else "",
        "user_id":         f"usr-{random.randint(1000, 9999)}" if random.random() > 0.05 else "",
        "response_time_ms": random.randint(10, 8000) if random.random() > 0.03 else "",
        "status_code":     status if random.random() > 0.01 else "",
        "bytes_sent":      random.randint(100, 500000) if random.random() > 0.02 else "",
        "region":          random.choice(REGIONS),
        "environment":     random.choice(ENVIRONMENTS),
    }


def generate(output_path: str, num_rows: int = 10_000):
    os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)

    end   = datetime.utcnow()
    start = end - timedelta(days=7)

    fieldnames = [
        "timestamp", "log_level", "service_name", "host", "message",
        "request_id", "user_id", "response_time_ms", "status_code",
        "bytes_sent", "region", "environment"
    ]

    # Introduce ~1% exact duplicates to test deduplication
    rows = [generate_log_row(start, end) for _ in range(int(num_rows * 0.99))]
    duplicates = random.sample(rows, k=int(num_rows * 0.01))
    rows.extend(duplicates)
    random.shuffle(rows)

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Generated {len(rows):,} log records → {output_path}")


if __name__ == "__main__":
    generate("data/raw/sample_logs.csv", num_rows=10_000)
