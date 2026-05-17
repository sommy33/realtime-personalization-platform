import logging
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, LongType
from delta.tables import DeltaTable

from src.common.logger import get_logger
from src.common.delta_writer import DeltaWriter

logger = get_logger(__name__)

class ProductsSCD2Pipeline:
    """
    Silver layer pipeline for the Products dimension.
    Processes CDC events from bronze_mysql_cdc_raw and maintains an SCD Type 2 table.
    Tracks price changes, category changes, etc. Ensures replay-safety via Delta MERGE.
    """
    def __init__(self, spark: SparkSession, source_table_path: str, target_table_path: str, checkpoint_path: str):
        self.spark = spark
        self.source_table_path = source_table_path
        self.target_table_path = target_table_path
        self.checkpoint_path = checkpoint_path

    def _get_after_payload_schema(self) -> StructType:
        """Schema for the CDC 'after' payload for the products table."""
        return StructType([
            StructField("item_id", StringType(), True),
            StructField("category_id", StringType(), True),
            StructField("brand_id", StringType(), True),
            StructField("price", DoubleType(), True),
            StructField("is_active", BooleanType(), True)
        ])

    def read_bronze_stream(self) -> DataFrame:
        """Reads raw CDC data from the Bronze layer."""
        logger.info(f"Reading stream from Bronze table: {self.source_table_path} for products")
        return self.spark.readStream \
            .format("delta") \
            .load(self.source_table_path) \
            .filter(F.col("source_table") == 'products')

    def derive_price_bucket(self, price_col):
        """Derives price_bucket based on price."""
        return F.when(price_col < 500, "LOW") \
                .when((price_col >= 500) & (price_col < 1500), "MID") \
                .when(price_col >= 1500, "HIGH") \
                .otherwise("UNKNOWN")

    def prepare_microbatch(self, batch_df: DataFrame) -> DataFrame:
        """
        Parses payload, derives price_bucket, and deduplicates micro-batch
        to retain only the latest change per item_id.
        """
        schema = self._get_after_payload_schema()
        
        parsed_df = batch_df.filter(F.col("after").isNotNull()) \
            .withColumn("parsed", F.from_json(F.col("after"), schema)) \
            .select(
                F.col("parsed.item_id"),
                F.col("parsed.category_id"),
                F.col("parsed.brand_id"),
                F.col("parsed.price"),
                self.derive_price_bucket(F.col("parsed.price")).alias("price_bucket"),
                F.col("parsed.is_active"),
                F.col("ts_ms").alias("source_event_ts"),
                F.col("op")
            )

        # Deduplicate micro-batch: latest update per item_id
        window_spec = Window.partitionBy("item_id").orderBy(F.col("source_event_ts").desc())
        dedup_df = parsed_df.withColumn("rank", F.row_number().over(window_spec)) \
            .filter(F.col("rank") == 1) \
            .drop("rank")
            
        return dedup_df

    def process_batch(self, batch_df: DataFrame, batch_id: int):
        """
        foreachBatch logic to perform SCD Type 2 MERGE for products.
        """
        if batch_df.isEmpty():
            return

        logger.info(f"Processing batch {batch_id} for Silver Products SCD2")
        
        source_df = self.prepare_microbatch(batch_df)
        
        if source_df.isEmpty():
            return
            
        if not DeltaTable.isDeltaTable(self.spark, self.target_table_path):
            self._initialize_target_table(source_df)
            return

        target_table = DeltaTable.forPath(self.spark, self.target_table_path)
        
        # Calculate incrementing version
        target_active_df = target_table.toDF().filter(F.col("is_current") == True).select("item_id", "record_version")
        
        enriched_source_df = source_df.join(target_active_df, "item_id", "left_outer") \
            .withColumn("next_version", F.coalesce(F.col("record_version") + 1, F.lit(1))) \
            .drop("record_version")

        # Staged Updates: we union records to close existing ones and records to insert as active
        close_records = enriched_source_df.withColumn("mergeKey", F.col("item_id"))
        insert_records = enriched_source_df.withColumn("mergeKey", F.lit(None).cast(StringType()))
        
        staged_updates = close_records.unionByName(insert_records)

        # Delta MERGE
        target_table.alias("t").merge(
            staged_updates.alias("s"),
            "t.item_id = s.mergeKey"
        ).whenMatchedUpdate(
            condition="t.is_current = true AND t.source_event_ts < s.source_event_ts",
            set={
                "is_current": F.lit(False),
                "effective_to_ts": "s.source_event_ts"
            }
        ).whenNotMatchedInsert(
            condition="s.op != 'd'",
            values={
                "item_id": "s.item_id",
                "category_id": "s.category_id",
                "brand_id": "s.brand_id",
                "price": "s.price",
                "price_bucket": "s.price_bucket",
                "is_active": "s.is_active",
                "effective_from_ts": "s.source_event_ts",
                "effective_to_ts": F.lit(None).cast(LongType()),
                "is_current": F.lit(True),
                "record_version": "s.next_version",
                "source_event_ts": "s.source_event_ts",
                "ingest_ts": F.current_timestamp()
            }
        ).execute()

    def _initialize_target_table(self, source_df: DataFrame):
        """Initializes the target Delta table if it doesn't exist."""
        logger.info(f"Initializing target Delta table at {self.target_table_path}")
        initial_df = source_df.filter(F.col("op") != 'd').select(
            "item_id", "category_id", "brand_id", "price", "price_bucket", "is_active",
            F.col("source_event_ts").alias("effective_from_ts"),
            F.lit(None).cast(LongType()).alias("effective_to_ts"),
            F.lit(True).alias("is_current"),
            F.lit(1).alias("record_version"),
            "source_event_ts",
            F.current_timestamp().alias("ingest_ts")
        )
        initial_df.write.format("delta").mode("overwrite").save(self.target_table_path)

    def run(self):
        """Starts the streaming query."""
        df = self.read_bronze_stream()
        return DeltaWriter.merge_stream(
            df=df,
            checkpoint_path=self.checkpoint_path,
            merge_func=self.process_batch,
            query_name="silver_products_scd2"
        )
