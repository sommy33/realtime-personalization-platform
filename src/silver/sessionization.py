import logging
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StringType

from src.common.logger import get_logger
from src.common.delta_writer import DeltaWriter

logger = get_logger(__name__)

class SessionizationPipeline:
    """
    Silver layer pipeline for reconstructing user sessions from clickstream events.
    Uses Spark Structured Streaming session windows to aggregate metrics with bounded state.
    """
    def __init__(self, spark: SparkSession, source_table_path: str, target_table_path: str, checkpoint_path: str, session_timeout: str = "30 minutes", watermark_delay: str = "30 minutes"):
        self.spark = spark
        self.source_table_path = source_table_path
        self.target_table_path = target_table_path
        self.checkpoint_path = checkpoint_path
        self.session_timeout = session_timeout
        self.watermark_delay = watermark_delay

    def read_silver_stream(self) -> DataFrame:
        """Reads cleansed clickstream data from Silver layer."""
        logger.info(f"Reading stream from Silver table: {self.source_table_path}")
        return self.spark.readStream \
            .format("delta") \
            .load(self.source_table_path)

    def process_stream(self, df: DataFrame) -> DataFrame:
        """
        Applies watermarking, creates session windows, and aggregates metrics.
        """
        # Create a unified ID for sessionization (user_id if logged in, else anonymous_id)
        # also reconstruct event_timestamp from event_ts (epoch millis) because we need it for watermarks
        enriched_df = df.withColumn("unified_id", F.coalesce(F.col("user_id"), F.col("anonymous_id"))) \
                        .withColumn("event_timestamp", F.timestamp_seconds(F.col("event_ts") / 1000))

        # Apply Watermark using event_timestamp
        watermarked_df = enriched_df.withWatermark("event_timestamp", self.watermark_delay)

        # Apply Session Window Aggregation
        # A session window groups events by unified_id and gaps of inactivity > session_timeout
        sessionized_df = watermarked_df.groupBy(
            F.session_window(F.col("event_timestamp"), self.session_timeout).alias("session_window"),
            F.col("unified_id")
        ).agg(
            F.first("user_id", ignorenulls=True).alias("user_id"),
            F.first("anonymous_id", ignorenulls=True).alias("anonymous_id"),
            
            # Metrics
            F.count("event_id").alias("total_events"),
            F.sum(F.when(F.col("event_type") == "page_view", 1).otherwise(0)).alias("total_page_views"),
            F.sum(F.when(F.col("event_type") == "product_view", 1).otherwise(0)).alias("total_product_views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("total_cart_events"),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("total_purchase_events"),
            
            F.approx_count_distinct("item_id").alias("distinct_items_viewed"),
            F.approx_count_distinct("category_id").alias("distinct_categories_viewed"),
            
            # Context attributes
            F.first("device_type").alias("primary_device_type"),
            F.first("platform").alias("platform"),
            F.max("is_logged_in").alias("is_logged_in") # If they logged in anytime during the session
        )

        # Final Formatting
        # Calculate session start and end from the session_window struct
        final_df = sessionized_df.select(
            # Generate deterministic session_id
            F.md5(F.concat_ws("_", F.col("unified_id"), F.col("session_window.start").cast(StringType()))).alias("session_id"),
            F.col("user_id"),
            F.col("anonymous_id"),
            F.col("session_window.start").alias("session_start_ts"),
            F.col("session_window.end").alias("session_end_ts"),
            (F.unix_timestamp(F.col("session_window.end")) - F.unix_timestamp(F.col("session_window.start"))).alias("session_duration_seconds"),
            F.col("total_events"),
            F.col("total_page_views"),
            F.col("total_product_views"),
            F.col("total_cart_events"),
            F.col("total_purchase_events"),
            F.col("distinct_items_viewed"),
            F.col("distinct_categories_viewed"),
            F.col("primary_device_type"),
            F.col("platform"),
            F.col("is_logged_in"),
            F.to_date(F.col("session_window.start")).alias("event_date"),
            F.current_timestamp().alias("ingest_ts")
        )

        return final_df

    def run(self):
        """Starts the streaming query writing append-only sessions to Delta."""
        df = self.read_silver_stream()
        processed_df = self.process_stream(df)
        
        # Append mode is used with session windows in structured streaming when events cross watermarks.
        return DeltaWriter.append_stream(
            df=processed_df,
            checkpoint_path=self.checkpoint_path,
            table_path=self.target_table_path,
            query_name="silver_sessions_agg"
        )
