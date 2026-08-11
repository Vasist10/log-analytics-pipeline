"""
Data Quality Framework
Configurable, multi-check DQ engine for Bronze and Silver layers.
Each check produces a pass/fail result and a score contribution.
"""

import logging
from dataclasses import dataclass, field
from typing import List, Dict, Any, Optional
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


@dataclass
class DQCheck:
    """Represents a single data quality check definition."""
    name: str
    description: str
    column: Optional[str]
    threshold: float          # Minimum acceptable rate (0.0 – 1.0)
    weight: float = 1.0       # Weight in overall score calculation
    critical: bool = False    # If True, pipeline aborts on failure


@dataclass
class DQResult:
    """Result of a single DQ check."""
    check_name: str
    description: str
    passed: bool
    actual_value: float
    threshold: float
    score: float
    critical: bool
    details: Dict[str, Any] = field(default_factory=dict)


# Layer-specific check configurations
BRONZE_CHECKS: List[DQCheck] = [
    DQCheck("null_event_timestamp",  "event_timestamp must be non-null",   "event_timestamp",  threshold=0.99, weight=2.0, critical=True),
    DQCheck("null_service_name",     "service_name must be non-null",       "service_name",     threshold=0.98, weight=1.5),
    DQCheck("null_log_level",        "log_level must be non-null",          "log_level",        threshold=0.97, weight=1.0),
    DQCheck("null_host",             "host must be non-null",               "host",             threshold=0.95, weight=1.0),
    DQCheck("valid_log_level",       "log_level must be a known level",     "log_level",        threshold=0.95, weight=1.0),
    DQCheck("null_request_id",       "request_id should be populated",      "request_id",       threshold=0.90, weight=0.8),
]

SILVER_CHECKS: List[DQCheck] = [
    DQCheck("null_event_timestamp",  "event_timestamp non-null after parse",  "event_timestamp",  threshold=1.00, weight=2.0, critical=True),
    DQCheck("null_service_name",     "service_name non-null",                  "service_name",     threshold=0.99, weight=1.5),
    DQCheck("valid_status_code",     "status_code in valid HTTP range",         "status_code",      threshold=0.95, weight=1.0),
    DQCheck("valid_response_time",   "response_time_ms > 0 when present",      "response_time_ms", threshold=0.95, weight=1.0),
    DQCheck("valid_bytes_sent",      "bytes_sent >= 0 when present",           "bytes_sent",       threshold=0.97, weight=0.8),
]

LAYER_CHECKS = {
    "bronze": BRONZE_CHECKS,
    "silver": SILVER_CHECKS,
}


class DataQualityFramework:
    """
    Configurable Data Quality engine for PySpark DataFrames.

    Usage:
        dq = DataQualityFramework(spark)
        result = dq.run_checks(df, layer="bronze")
        print(result["overall_score"])   # e.g. 0.94
    """

    def __init__(self, spark: SparkSession, fail_threshold: float = 0.80):
        self.spark = spark
        self.fail_threshold = fail_threshold

    def run_checks(self, df: DataFrame, layer: str) -> Dict[str, Any]:
        """
        Execute all DQ checks for the given layer.

        Returns a dictionary with:
        - overall_score (float)
        - passed (bool)
        - checks (List[DQResult])
        - total_records (int)
        """
        checks = LAYER_CHECKS.get(layer)
        if not checks:
            raise ValueError(f"No DQ checks configured for layer '{layer}'")

        total_records = df.count()
        logger.info(f"DQ [{layer.upper()}]: Running {len(checks)} checks on {total_records:,} records")

        results: List[DQResult] = []

        for check in checks:
            result = self._execute_check(df, check, total_records)
            results.append(result)

            status = "✓ PASS" if result.passed else "✗ FAIL"
            logger.info(
                f"  {status} | {check.name:<30} | "
                f"actual={result.actual_value:.4f} | "
                f"threshold={check.threshold:.4f} | "
                f"score={result.score:.4f}"
            )

            if check.critical and not result.passed:
                logger.error(f"CRITICAL check failed: {check.name}. Pipeline will abort.")

        overall_score = self._compute_weighted_score(results, checks)
        passed = overall_score >= self.fail_threshold

        summary = {
            "layer": layer,
            "total_records": total_records,
            "checks_run": len(checks),
            "checks_passed": sum(1 for r in results if r.passed),
            "checks_failed": sum(1 for r in results if not r.passed),
            "overall_score": round(overall_score, 4),
            "passed": passed,
            "checks": [self._result_to_dict(r) for r in results],
        }

        logger.info(
            f"DQ [{layer.upper()}] Summary: score={overall_score:.2%} | "
            f"{'PASSED' if passed else 'FAILED'}"
        )
        return summary

    def _execute_check(self, df: DataFrame, check: DQCheck, total: int) -> DQResult:
        """Dispatch to the correct check implementation."""
        col = check.column

        if check.name.startswith("null_"):
            null_count = df.filter(F.col(col).isNull()).count()
            non_null_rate = 1.0 - (null_count / total) if total > 0 else 0.0
            passed = non_null_rate >= check.threshold
            return DQResult(
                check_name=check.name,
                description=check.description,
                passed=passed,
                actual_value=non_null_rate,
                threshold=check.threshold,
                score=non_null_rate if passed else non_null_rate * 0.5,
                critical=check.critical,
                details={"null_count": null_count, "null_rate": 1 - non_null_rate}
            )

        elif check.name == "valid_log_level":
            valid_levels = {"DEBUG", "INFO", "WARN", "WARNING", "ERROR", "CRITICAL", "FATAL", "UNKNOWN"}
            invalid_count = df.filter(~F.col(col).isin(list(valid_levels))).count()
            valid_rate = 1.0 - (invalid_count / total) if total > 0 else 0.0
            passed = valid_rate >= check.threshold
            return DQResult(
                check_name=check.name, description=check.description, passed=passed,
                actual_value=valid_rate, threshold=check.threshold,
                score=valid_rate if passed else valid_rate * 0.5,
                critical=check.critical, details={"invalid_count": invalid_count}
            )

        elif check.name == "valid_status_code":
            non_null_df = df.filter(F.col(col).isNotNull())
            nn_count = non_null_df.count()
            if nn_count == 0:
                return DQResult(check.name, check.description, True, 1.0, check.threshold, 1.0, check.critical)
            invalid = non_null_df.filter(
                (F.col(col) < 100) | (F.col(col) >= 600)
            ).count()
            valid_rate = 1.0 - (invalid / nn_count)
            passed = valid_rate >= check.threshold
            return DQResult(check.name, check.description, passed, valid_rate, check.threshold,
                            valid_rate if passed else valid_rate * 0.5, check.critical, {"invalid_count": invalid})

        elif check.name == "valid_response_time":
            non_null_df = df.filter(F.col(col).isNotNull())
            nn_count = non_null_df.count()
            if nn_count == 0:
                return DQResult(check.name, check.description, True, 1.0, check.threshold, 1.0, check.critical)
            invalid = non_null_df.filter(F.col(col) <= 0).count()
            valid_rate = 1.0 - (invalid / nn_count)
            passed = valid_rate >= check.threshold
            return DQResult(check.name, check.description, passed, valid_rate, check.threshold,
                            valid_rate if passed else valid_rate * 0.5, check.critical, {"invalid_count": invalid})

        elif check.name == "valid_bytes_sent":
            non_null_df = df.filter(F.col(col).isNotNull())
            nn_count = non_null_df.count()
            if nn_count == 0:
                return DQResult(check.name, check.description, True, 1.0, check.threshold, 1.0, check.critical)
            invalid = non_null_df.filter(F.col(col) < 0).count()
            valid_rate = 1.0 - (invalid / nn_count)
            passed = valid_rate >= check.threshold
            return DQResult(check.name, check.description, passed, valid_rate, check.threshold,
                            valid_rate if passed else valid_rate * 0.5, check.critical, {"invalid_count": invalid})

        # Fallback — return neutral pass
        return DQResult(check.name, check.description, True, 1.0, check.threshold, 1.0, check.critical)

    def _compute_weighted_score(self, results: List[DQResult], checks: List[DQCheck]) -> float:
        """Weighted average score across all checks."""
        total_weight = sum(c.weight for c in checks)
        if total_weight == 0:
            return 0.0
        weighted_sum = sum(r.score * c.weight for r, c in zip(results, checks))
        return weighted_sum / total_weight

    @staticmethod
    def _result_to_dict(r: DQResult) -> dict:
        return {
            "check": r.check_name,
            "description": r.description,
            "passed": r.passed,
            "actual": round(r.actual_value, 4),
            "threshold": r.threshold,
            "score": round(r.score, 4),
            "critical": r.critical,
            "details": r.details,
        }
