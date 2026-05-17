from pyspark.sql import SparkSession, DataFrame
import pyspark.sql.functions as F
from pyspark.sql.types import StringType
from src.bronze.schemas.cdc_schema import get_cdc_schema
from src.bronze.dlq_handler import DLQHandler
from src.common.logger import get_logger

logger = get_logger(__name__)

class MySQLCDCStreamIngester:
    """
    Ingests raw CDC events from MySQL via EventHub/Kafka into the Bronze layer.
    Features:
    - Parses Debezium-style payloads
    - Preserves before/after payloads for downstream SCD Type 2 construction
    - Append-only immutable Delta writes
    - Replay-safe through Checkpointing
    """
    def __init__(self, spark: SparkSession, kafka_config: dict, table_path: str, checkpoint_path: str, dlq_handler: DLQHandler):
        self.spark = spark
        self.kafka_config = kafka_config
        self.table_path = table_path
        self.checkpoint_path = checkpoint_path
        self.dlq_handler = dlq_handler
        self.schema = get_cdc_schema()

    def read_stream(self) -> DataFrame:
        """Reads raw bytes stream from Kafka."""
        reader = self.spark.readStream.format("kafka")
        for k, v in self.kafka_config.items():
            reader = reader.option(k, v)
        return reader.load()

    def process_and_write(self, df: DataFrame):
        """
        Parses Kafka value, handles malformed events via DLQ, and writes to Delta.
        """
        logger.info("Setting up CDC stream processing")
        
        # Parse the raw JSON payload
        parsed_df = df.select(
            F.col("value").cast("string").alias("raw_payload")
        ).withColumn(
            "parsed", F.from_json(F.col("raw_payload"), self.schema)
        )

        # DLQ handling: If parsed struct is fully null but raw payload existed, it's malformed
        # A more robust check could look for required fields like 'event_id'
        is_valid_expr = F.col("parsed.event_id").isNotNull()
        
        valid_df, invalid_df = self.dlq_handler.filter_and_route(parsed_df, is_valid_expr)
        
        # Route invalid records to DLQ
        self.dlq_handler.write_to_dlq(
            invalid_df.withColumn("error_reason", F.lit("Malformed JSON or missing event_id")), 
            "mysql_cdc_ingest"
        )

        # Select target columns for valid records
        final_df = valid_df.select(
            F.col("parsed.event_id"),
            F.col("parsed.source_db"),
            F.col("parsed.source_table"),
            F.col("parsed.op"),
            F.col("parsed.before"),
            F.col("parsed.after"),
            F.col("parsed.ts_ms"),
            F.col("parsed.binlog_file"),
            F.col("parsed.binlog_pos"),
            F.col("parsed.transaction_id"),
            F.col("parsed.schema_version"),
            F.col("parsed.connector_offset"),
            F.current_timestamp().alias("ingest_ts")
        )

        # Write to Delta
        query = final_df.writeStream \
            .format("delta") \
            .outputMode("append") \
            .option("checkpointLocation", self.checkpoint_path) \
            .start(self.table_path)

        return query
