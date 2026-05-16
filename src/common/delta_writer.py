"""
Delta Writer utility.
Provides standardized streaming and batch write operations to Delta Lake.
"""
from pyspark.sql.streaming import DataStreamWriter
from pyspark.sql import DataFrame
from src.common.logger import get_logger

logger = get_logger(__name__)

class DeltaWriter:
    @staticmethod
    def append_stream(df: DataFrame, checkpoint_path: str, table_path: str, query_name: str) -> DataStreamWriter:
        """
        Configures an append-only write stream to a Delta table.
        Used primarily for the Bronze layer.
        
        Args:
            df (DataFrame): Input streaming DataFrame.
            checkpoint_path (str): Checkpoint location.
            table_path (str): Target Delta table location.
            query_name (str): Name of the streaming query.
            
        Returns:
            DataStreamWriter: Configured stream writer.
        """
        logger.info(f"Configuring append stream to {table_path} for query {query_name}")
        return (df.writeStream
                .format("delta")
                .outputMode("append")
                .queryName(query_name)
                .option("checkpointLocation", checkpoint_path)
                .start(table_path))

    @staticmethod
    def merge_stream(df: DataFrame, checkpoint_path: str, merge_func, query_name: str) -> DataStreamWriter:
        """
        Configures a stream writer that uses a foreachBatch function for Delta MERGE.
        Used primarily for Silver (SCD2) and Gold (Upserts).
        
        Args:
            df (DataFrame): Input streaming DataFrame.
            checkpoint_path (str): Checkpoint location.
            merge_func (callable): Function handling the merge logic per micro-batch.
            query_name (str): Name of the streaming query.
            
        Returns:
            DataStreamWriter: Configured stream writer.
        """
        logger.info(f"Configuring merge stream for query {query_name}")
        return (df.writeStream
                .foreachBatch(merge_func)
                .outputMode("update")
                .queryName(query_name)
                .option("checkpointLocation", checkpoint_path)
                .start())
