"""
Metrics Writer — persists pipeline run metrics to JSON for observability.
"""

import json
import logging
import os
from datetime import datetime
from typing import Any, Dict

logger = logging.getLogger(__name__)


class MetricsWriter:
    """Writes pipeline run metrics to a JSON file for observability / audit."""

    def __init__(self, output_path: str, run_id: str):
        self.output_path = output_path
        self.run_id = run_id
        self.metrics_dir = os.path.join(output_path, "_pipeline_metrics")
        os.makedirs(self.metrics_dir, exist_ok=True)

    def write(self, metrics: Dict[str, Any]) -> str:
        """Serialize and write metrics to a JSON file."""
        metrics["written_at"] = datetime.utcnow().isoformat()
        filepath = os.path.join(self.metrics_dir, f"run_{self.run_id}.json")

        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(metrics, f, indent=2, default=str)

        logger.info(f"Metrics written to: {filepath}")
        return filepath
