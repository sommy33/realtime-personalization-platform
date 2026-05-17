from pyspark.sql import SparkSession
import yaml
from src.common.logger import get_logger
from src.common.spark_session import create_spark_session
from src.bronze.ingest_mysql_cdc import MySQLCDCStreamIngester
from src.bronze.ingest_clickstream import ClickstreamIngester
from src.bronze.dlq_handler import DLQHandler

logger = get_logger(__name__)

class BronzePipelineRunner:
    """
    Runner for the Bronze Layer.
    Responsibilities:
    - Initialize SparkSession
    - Load configs
    - Launch and manage streaming jobs
    """
    def __init__(self, config_name: str = "bronze.yaml"):
        from src.common.config_loader import ConfigLoader
        loader = ConfigLoader()
        self.config = loader.load_yaml(config_name)
        self.spark = self._init_spark()

    def _init_spark(self) -> SparkSession:
        logger.info("Initializing SparkSession for Bronze Pipeline")
        spark_conf = self.config.get("spark", {})
        return create_spark_session("BronzePipeline", spark_conf)

    def run(self):
        """Starts all streams and awaits termination."""
        logger.info("Starting Bronze Streams")
        
        bronze_conf = self.config.get("bronze", {})
        dlq_conf = bronze_conf.get("dlq", {})
        cdc_conf = bronze_conf.get("cdc", {})
        clickstream_conf = bronze_conf.get("clickstream", {})

        # Setup DLQ Handler
        dlq_handler = DLQHandler(
            dlq_table_path=dlq_conf.get("table_path"),
            checkpoint_path=dlq_conf.get("checkpoint_path")
        )

        active_queries = []

        # 1. CDC Stream
        if cdc_conf.get("enabled", True):
            cdc_ingester = MySQLCDCStreamIngester(
                spark=self.spark,
                kafka_config=cdc_conf.get("kafka", {}),
                table_path=cdc_conf.get("table_path"),
                checkpoint_path=cdc_conf.get("checkpoint_path"),
                dlq_handler=dlq_handler
            )
            raw_cdc_df = cdc_ingester.read_stream()
            cdc_query = cdc_ingester.process_and_write(raw_cdc_df)
            active_queries.append(cdc_query)

        # 2. Clickstream Stream
        if clickstream_conf.get("enabled", True):
            cs_ingester = ClickstreamIngester(
                spark=self.spark,
                kafka_config=clickstream_conf.get("kafka", {}),
                table_path=clickstream_conf.get("table_path"),
                checkpoint_path=clickstream_conf.get("checkpoint_path"),
                dlq_handler=dlq_handler
            )
            raw_cs_df = cs_ingester.read_stream()
            cs_query = cs_ingester.process_and_write(raw_cs_df)
            active_queries.append(cs_query)

        # Await termination for all active queries
        for query in active_queries:
            query.awaitTermination()

if __name__ == "__main__":
    runner = BronzePipelineRunner("bronze.yaml")
    runner.run()
