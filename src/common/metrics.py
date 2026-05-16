"""
Metrics utility.
Hooks for recording streaming metrics, latency, and throughput.
"""
from src.common.logger import get_logger

logger = get_logger(__name__)

class PipelineMetrics:
    """
    A placeholder class for metric emission.
    In a real system, this would integrate with Datadog, Prometheus, or Databricks Autoloader metrics.
    """
    @staticmethod
    def record_ingestion_count(pipeline: str, count: int):
        logger.info(f"METRIC: [{pipeline}] Ingested {count} records")

    @staticmethod
    def record_dlq_count(pipeline: str, count: int):
        logger.warning(f"METRIC: [{pipeline}] Sent {count} records to DLQ")

    @staticmethod
    def record_latency(pipeline: str, latency_ms: float):
        logger.info(f"METRIC: [{pipeline}] Processing latency: {latency_ms} ms")

# Example usage:
# PipelineMetrics.record_ingestion_count("bronze_cdc", 1500)
