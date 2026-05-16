"""
SparkSession factory.
Initializes PySpark with necessary Delta Lake and Event Hub configurations.
"""
from pyspark.sql import SparkSession
from typing import Dict, Any
from src.common.logger import get_logger

logger = get_logger(__name__)

def create_spark_session(app_name: str, spark_configs: Dict[str, Any] = None) -> SparkSession:
    """
    Creates a SparkSession tuned for Structured Streaming and Delta Lake.
    
    Args:
        app_name (str): Application name.
        spark_configs (dict): Additional Spark configurations.
        
    Returns:
        SparkSession: The configured SparkSession.
    """
    builder = SparkSession.builder.appName(app_name)
    
    # Base Delta Lake Configurations
    builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
                     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    
    # Required packages for Delta and EventHub (Kafka)
    # Using open source Kafka connector for Azure Event Hub
    packages = [
        "io.delta:delta-spark_2.12:3.1.0",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    ]
    builder = builder.config("spark.jars.packages", ",".join(packages))
    
    # Apply additional configs if provided
    if spark_configs:
        for key, value in spark_configs.items():
            builder = builder.config(key, str(value))
            
    logger.info(f"Building SparkSession for app: {app_name}")
    return builder.getOrCreate()

# Example usage:
# spark = create_spark_session("BronzeIngestion", {"spark.sql.shuffle.partitions": "10"})
