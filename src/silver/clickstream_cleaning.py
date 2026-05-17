import logging
import json
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType
from delta.tables import DeltaTable

from src.common.logger import get_logger
from src.common.delta_writer import DeltaWriter

logger = get_logger(__name__)

class ClickstreamCleaningPipeline:
    """
    Silver layer pipeline for Clickstream events.
    Cleans, deduplicates (with watermarking), and writes append-only to Delta.
    Ensures replay-safety and handles late-arriving events within the watermark window.
    """
    def __init__(self, spark: SparkSession, source_table_path: str, target_table_path: str, checkpoint_path: str, watermark_delay: str = "10 minutes"):
        self.spark = spark
        self.source_table_path = source_table_path
        self.target_table_path = target_table_path
        self.checkpoint_path = checkpoint_path
        self.watermark_delay = watermark_delay

    def _get_raw_payload_schema(self) -> StructType:
        """Schema for the clickstream raw_payload JSON."""
        return StructType([
            StructField("event_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("anonymous_id", StringType(), True),
            StructField("session_hint", StringType(), True),
            StructField("item_id", StringType(), True),
            StructField("category_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("page_url", StringType(), True),
            StructField("referrer", StringType(), True),
            StructField("device_type", StringType(), True),
            StructField("platform", StringType(), True),
            StructField("event_source", StringType(), True)
        ])

    def read_bronze_stream(self) -> DataFrame:
        """Reads raw clickstream data from Bronze layer as a stream."""
        logger.info(f"Reading stream from Bronze table: {self.source_table_path}")
        return self.spark.readStream \
            .format("delta") \
            .load(self.source_table_path)

    def process_stream(self, df: DataFrame) -> DataFrame:
        """
        Applies transformations, watermarking, and deduplication.
        """
        # Bronze schema contains raw_payload and some parsed fields.
        # We re-parse or rely on raw_payload to get all necessary fields.
        schema = self._get_raw_payload_schema()
        
        parsed_df = df.filter(F.col("raw_payload").isNotNull()) \
            .withColumn("parsed", F.from_json(F.col("raw_payload"), schema))

        # Convert event_ts (epoch millis) to TimestampType for watermarking
        # Bronze already has event_ts. We fall back to parsed if missing.
        enriched_df = parsed_df.withColumn("event_timestamp", F.timestamp_seconds(F.col("event_ts") / 1000)) \
            .withColumn("event_date", F.to_date(F.col("event_timestamp"))) \
            .withColumn("event_hour", F.hour(F.col("event_timestamp"))) \
            .withColumn("is_logged_in", F.col("parsed.user_id").isNotNull() & (F.col("parsed.user_id") != ""))

        # Apply watermarking and deduplication
        # Late-arriving events beyond watermark_delay are dropped by Spark during dropDuplicates
        dedup_df = enriched_df \
            .withWatermark("event_timestamp", self.watermark_delay) \
            .dropDuplicates(["event_id"])

        # Select target columns
        final_df = dedup_df.select(
            F.col("parsed.event_id").alias("event_id"),
            F.col("parsed.user_id").alias("user_id"),
            F.col("parsed.anonymous_id").alias("anonymous_id"),
            F.col("parsed.session_hint").alias("session_hint"),
            F.col("parsed.item_id").alias("item_id"),
            F.col("parsed.category_id").alias("category_id"),
            F.col("parsed.event_type").alias("event_type"),
            F.col("parsed.page_url").alias("page_url"),
            F.col("parsed.referrer").alias("referrer"),
            F.col("parsed.device_type").alias("device_type"),
            F.col("parsed.platform").alias("platform"),
            F.col("event_ts").alias("event_ts"),
            F.col("event_date").alias("event_date"),
            F.col("event_hour").alias("event_hour"),
            F.col("is_logged_in").alias("is_logged_in"),
            F.col("parsed.event_source").alias("event_source"),
            F.current_timestamp().alias("ingest_ts")
        )

        return final_df

    def run(self):
        """Starts the streaming query writing to Delta."""
        df = self.read_bronze_stream()
        processed_df = self.process_stream(df)
        
        return DeltaWriter.append_stream(
            df=processed_df,
            checkpoint_path=self.checkpoint_path,
            table_path=self.target_table_path,
            query_name="silver_clickstream_cleaning"
        )
