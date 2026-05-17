from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
from src.bronze.schemas.clickstream_schema import get_clickstream_schema
from src.bronze.dlq_handler import DLQHandler
from src.common.logger import get_logger

logger = get_logger(__name__)

class ClickstreamIngester:
    """
    Ingests clickstream events from EventHub/Kafka into the Bronze layer.
    Features:
    - Parses raw clickstream JSON
    - Preserves the raw payload alongside structured fields
    - Malformed events routed to DLQ
    - Append-only immutable Delta writes
    """
    def __init__(self, spark: SparkSession, kafka_config: dict, table_path: str, checkpoint_path: str, dlq_handler: DLQHandler):
        self.spark = spark
        self.kafka_config = kafka_config
        self.table_path = table_path
        self.checkpoint_path = checkpoint_path
        self.dlq_handler = dlq_handler
        self.schema = get_clickstream_schema()

    def read_stream(self) -> DataFrame:
        """Reads raw bytes stream from Kafka."""
        reader = self.spark.readStream.format("kafka")
        for k, v in self.kafka_config.items():
            reader = reader.option(k, v)
        return reader.load()

    def process_and_write(self, df: DataFrame):
        """
        Parses JSON, validates, and writes to Delta.
        """
        logger.info("Setting up Clickstream stream processing")
        
        parsed_df = df.select(
            F.col("value").cast("string").alias("raw_payload")
        ).withColumn(
            "parsed", F.from_json(F.col("raw_payload"), self.schema)
        )

        # Valid events should at least have an event_id and event_type
        is_valid_expr = F.col("parsed.event_id").isNotNull() & F.col("parsed.event_type").isNotNull()
        
        valid_df, invalid_df = self.dlq_handler.filter_and_route(parsed_df, is_valid_expr)
        
        # Route invalid to DLQ
        self.dlq_handler.write_to_dlq(
            invalid_df.withColumn("error_reason", F.lit("Missing event_id or event_type")), 
            "clickstream_ingest"
        )

        # Select target columns for valid records
        final_df = valid_df.select(
            F.col("parsed.event_id"),
            F.col("parsed.event_type"),
            F.col("parsed.user_id"),
            F.col("parsed.anonymous_id"),
            F.col("parsed.session_hint"),
            F.col("parsed.item_id"),
            F.col("parsed.page_url"),
            F.col("parsed.referrer"),
            F.col("parsed.device"),
            F.col("parsed.event_ts"),
            F.col("parsed.schema_version"),
            F.col("raw_payload"),
            F.current_timestamp().alias("ingest_ts")
        )

        # Write to Delta
        query = final_df.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", self.checkpoint_path) \
            .start(self.table_path)

        return query
