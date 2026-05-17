import logging
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, LongType
from delta.tables import DeltaTable

from src.common.logger import get_logger
from src.common.delta_writer import DeltaWriter

logger = get_logger(__name__)

class OrdersPipeline:
    """
    Silver layer pipeline for Orders.
    Processes CDC events from bronze_mysql_cdc_raw and maintains the latest valid state
    of each order. Uses Delta MERGE for replay-safe, exactly-once compatible updates.
    """
    def __init__(self, spark: SparkSession, source_table_path: str, target_table_path: str, checkpoint_path: str):
        self.spark = spark
        self.source_table_path = source_table_path
        self.target_table_path = target_table_path
        self.checkpoint_path = checkpoint_path

    def _get_payload_schema(self) -> StructType:
        """Schema for the CDC payload for the orders table."""
        return StructType([
            StructField("order_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("order_status", StringType(), True),
            StructField("payment_status", StringType(), True),
            StructField("shipment_status", StringType(), True),
            StructField("total_amount", DoubleType(), True),
            StructField("discount_amount", DoubleType(), True),
            StructField("tax_amount", DoubleType(), True),
            StructField("final_amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("order_created_ts", LongType(), True),
            StructField("order_updated_ts", LongType(), True)
        ])

    def read_bronze_stream(self) -> DataFrame:
        """Reads raw CDC data from the Bronze layer for orders."""
        logger.info(f"Reading stream from Bronze table: {self.source_table_path} for orders")
        return self.spark.readStream \
            .format("delta") \
            .load(self.source_table_path) \
            .filter(F.col("source_table") == 'orders')

    def prepare_microbatch(self, batch_df: DataFrame) -> DataFrame:
        """
        Parses payload and deduplicates micro-batch to retain only the latest change per order_id.
        """
        schema = self._get_payload_schema()
        
        # In a CDC event, 'after' contains the new state. For deletes ('op' == 'd'), 'after' might be null.
        # If 'after' is null, we try to use 'before' to at least get the order_id for logical deletes,
        # but typical transactional pipelines use 'after' for Upsert state.
        # Since we just track latest state, we'll parse 'after', and if it's a delete, we might flag it.
        # But for orders, they usually don't get hard deleted. We'll use coalesce to handle it safely.
        
        parsed_df = batch_df.withColumn("payload_str", F.coalesce(F.col("after"), F.col("before"))) \
            .filter(F.col("payload_str").isNotNull()) \
            .withColumn("parsed", F.from_json(F.col("payload_str"), schema)) \
            .select(
                F.col("parsed.order_id"),
                F.col("parsed.user_id"),
                F.col("parsed.order_status"),
                F.col("parsed.payment_status"),
                F.col("parsed.shipment_status"),
                F.col("parsed.total_amount"),
                F.col("parsed.discount_amount"),
                F.col("parsed.tax_amount"),
                F.col("parsed.final_amount"),
                F.col("parsed.currency"),
                F.col("parsed.order_created_ts"),
                F.col("parsed.order_updated_ts"),
                F.col("ts_ms").alias("source_event_ts"),
                F.col("op")
            )

        # Deduplicate micro-batch: latest update per order_id
        # If multiple events arrive for the same order_id in the same batch, we only want the latest one
        window_spec = Window.partitionBy("order_id").orderBy(F.col("source_event_ts").desc())
        dedup_df = parsed_df.withColumn("rank", F.row_number().over(window_spec)) \
            .filter(F.col("rank") == 1) \
            .drop("rank")
            
        return dedup_df

    def process_batch(self, batch_df: DataFrame, batch_id: int):
        """
        foreachBatch logic to perform Upsert MERGE for orders.
        """
        if batch_df.isEmpty():
            return

        logger.info(f"Processing batch {batch_id} for Silver Orders Pipeline")
        
        source_df = self.prepare_microbatch(batch_df)
        
        if source_df.isEmpty():
            return
            
        if not DeltaTable.isDeltaTable(self.spark, self.target_table_path):
            self._initialize_target_table(source_df)
            return

        target_table = DeltaTable.forPath(self.spark, self.target_table_path)
        
        # Delta MERGE based on latest source_event_ts
        # For 'd' (delete) operations, we could choose to delete the target record or mark as CANCELLED.
        # The prompt says "Handle: cancellations", meaning we might just update the status to CANCELLED 
        # if op == 'd'. Let's do that for safety.
        
        merge_source = source_df.withColumn(
            "merge_order_status",
            F.when(F.col("op") == "d", F.lit("CANCELLED")).otherwise(F.col("order_status"))
        )

        target_table.alias("t").merge(
            merge_source.alias("s"),
            "t.order_id = s.order_id"
        ).whenMatchedUpdate(
            condition="t.source_event_ts < s.source_event_ts",
            set={
                "user_id": "s.user_id",
                "order_status": "s.merge_order_status",
                "payment_status": "s.payment_status",
                "shipment_status": "s.shipment_status",
                "total_amount": "s.total_amount",
                "discount_amount": "s.discount_amount",
                "tax_amount": "s.tax_amount",
                "final_amount": "s.final_amount",
                "currency": "s.currency",
                "order_created_ts": "s.order_created_ts",
                "order_updated_ts": "s.order_updated_ts",
                "source_event_ts": "s.source_event_ts",
                "ingest_ts": F.current_timestamp()
            }
        ).whenNotMatchedInsert(
            condition="s.op != 'd'",
            values={
                "order_id": "s.order_id",
                "user_id": "s.user_id",
                "order_status": "s.order_status",
                "payment_status": "s.payment_status",
                "shipment_status": "s.shipment_status",
                "total_amount": "s.total_amount",
                "discount_amount": "s.discount_amount",
                "tax_amount": "s.tax_amount",
                "final_amount": "s.final_amount",
                "currency": "s.currency",
                "order_created_ts": "s.order_created_ts",
                "order_updated_ts": "s.order_updated_ts",
                "source_event_ts": "s.source_event_ts",
                "ingest_ts": F.current_timestamp()
            }
        ).execute()

    def _initialize_target_table(self, source_df: DataFrame):
        """Initializes the target Delta table if it doesn't exist."""
        logger.info(f"Initializing target Delta table at {self.target_table_path}")
        initial_df = source_df.filter(F.col("op") != 'd').select(
            "order_id",
            "user_id",
            "order_status",
            "payment_status",
            "shipment_status",
            "total_amount",
            "discount_amount",
            "tax_amount",
            "final_amount",
            "currency",
            "order_created_ts",
            "order_updated_ts",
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
            query_name="silver_orders_pipeline"
        )
