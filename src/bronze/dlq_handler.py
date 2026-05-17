from pyspark.sql import DataFrame
import pyspark.sql.functions as F
from src.common.logger import get_logger

logger = get_logger(__name__)

class DLQHandler:
    """
    Handles Dead Letter Queue (DLQ) operations for the Bronze ingestion layer.
    Ensures malformed records and schema validation failures are stored in an append-only
    Delta table for debugging, reprocessing, and alerting.
    """
    def __init__(self, dlq_table_path: str, checkpoint_path: str):
        self.dlq_table_path = dlq_table_path
        self.checkpoint_path = checkpoint_path

    def write_to_dlq(self, df_dlq: DataFrame, stream_name: str) -> None:
        """
        Writes bad records to the DLQ table.
        Args:
            df_dlq: DataFrame containing the bad records, expected to have a 'raw_payload' 
                    and 'error_reason' column.
            stream_name: Identifier for the stream producing the error.
        """
        if df_dlq.isEmpty():
            return

        logger.info(f"Writing malformed records to DLQ from stream: {stream_name}")
        
        # Enrich DLQ records with ingestion timestamp and stream origin
        enriched_dlq_df = df_dlq \
            .withColumn("stream_name", F.lit(stream_name)) \
            .withColumn("dlq_ingest_ts", F.current_timestamp())
            
        (enriched_dlq_df.writeStream
         .format("delta")
         .outputMode("append")
         .option("checkpointLocation", f"{self.checkpoint_path}/{stream_name}_dlq")
         .start(self.dlq_table_path))
         
    def filter_and_route(self, df: DataFrame, schema_condition) -> tuple[DataFrame, DataFrame]:
        """
        Splits a DataFrame into valid and invalid records based on a condition.
        Returns:
            Tuple of (valid_df, invalid_df)
        """
        # A simple implementation: valid is where schema condition is met, invalid is where it fails.
        valid_df = df.filter(schema_condition)
        invalid_df = df.filter(~schema_condition)
        
        return valid_df, invalid_df
