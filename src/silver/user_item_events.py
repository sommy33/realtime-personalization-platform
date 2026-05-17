import logging
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StringType

from src.common.logger import get_logger
from src.common.delta_writer import DeltaWriter

logger = get_logger(__name__)

class UserItemEventsPipeline:
    """
    Silver layer pipeline for normalizing user-item behavioral events.
    Unifies data from clickstream (and potentially orders).
    Outputs a consolidated fact table for ML feature engineering and recommendation systems.
    """
    def __init__(self, spark: SparkSession, click_source_path: str, orders_source_path: str, target_table_path: str, checkpoint_path: str, weights: dict):
        self.spark = spark
        self.click_source_path = click_source_path
        self.orders_source_path = orders_source_path
        self.target_table_path = target_table_path
        self.checkpoint_path = checkpoint_path
        self.weights = weights

    def read_streams(self) -> DataFrame:
        """
        Reads cleansed clickstream data.
        In a full implementation, we'd also read orders and do a stream-stream join or union.
        For simplicity and given order pipeline isn't guaranteed here, we base this on click events.
        """
        logger.info(f"Reading click events stream from: {self.click_source_path}")
        return self.spark.readStream.format("delta").load(self.click_source_path)

    def derive_interaction_weight(self, interaction_type_col):
        """Maps interaction types to integer weights for recommendation models."""
        return F.when(interaction_type_col == "PRODUCT_VIEW", F.lit(self.weights.get("product_view", 1))) \
                .when(interaction_type_col == "PRODUCT_CLICK", F.lit(self.weights.get("product_click", 2))) \
                .when(interaction_type_col == "ADD_TO_CART", F.lit(self.weights.get("add_to_cart", 5))) \
                .when(interaction_type_col == "PURCHASE", F.lit(self.weights.get("purchase", 10))) \
                .when(interaction_type_col == "WISHLIST_ADD", F.lit(self.weights.get("wishlist_add", 3))) \
                .otherwise(F.lit(0))

    def normalize_event_type(self, event_type_col):
        """Standardizes raw event types to our canonical interaction types."""
        return F.upper(event_type_col)

    def process_stream(self, df: DataFrame) -> DataFrame:
        """
        Normalizes interactions, assigns weights, and prepares the unified schema.
        Filters out events that don't relate to an item (e.g. generic page views).
        """
        # Filter for item-specific interactions
        item_events_df = df.filter(F.col("item_id").isNotNull() & (F.col("item_id") != ""))

        # Normalize types
        normalized_df = item_events_df.withColumn("interaction_type", self.normalize_event_type(F.col("event_type")))
        
        # Calculate weights
        weighted_df = normalized_df.withColumn("interaction_weight", self.derive_interaction_weight(F.col("interaction_type")))
        
        # Filter out 0 weight events (irrelevant to item recommendations)
        relevant_df = weighted_df.filter(F.col("interaction_weight") > 0)

        final_df = relevant_df.select(
            # Generate deterministic interaction ID
            F.md5(F.concat_ws("_", F.col("event_id"), F.col("interaction_type"))).alias("interaction_id"),
            F.col("user_id"),
            F.col("anonymous_id"),
            F.col("session_hint").alias("session_id"), # In lieu of a full join with silver_sessions
            F.col("item_id"),
            F.col("category_id"),
            F.col("interaction_type"),
            F.col("interaction_weight").cast("int"),
            F.col("event_ts"),
            F.col("event_date"),
            F.col("device_type"),
            F.col("platform"),
            
            # These would ideally be enriched via stream-stream join with silver_orders
            F.lit(None).cast(StringType()).alias("order_id"),
            F.lit(None).cast("int").alias("quantity"),
            F.lit(None).cast("double").alias("purchase_amount"),
            
            F.col("event_id").alias("source_event_id"),
            F.current_timestamp().alias("ingest_ts")
        )

        # Deduplicate to make processing replay-safe
        dedup_df = final_df.withWatermark("event_ts", "1 hours").dropDuplicates(["interaction_id"])

        return dedup_df

    def run(self):
        """Starts the streaming query writing to Delta."""
        df = self.read_streams()
        processed_df = self.process_stream(df)
        
        return DeltaWriter.append_stream(
            df=processed_df,
            checkpoint_path=self.checkpoint_path,
            table_path=self.target_table_path,
            query_name="silver_user_item_events"
        )
