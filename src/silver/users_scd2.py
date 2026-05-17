import json
import logging
from pyspark.sql import DataFrame, SparkSession
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType
from delta.tables import DeltaTable

from src.common.logger import get_logger
from src.common.delta_writer import DeltaWriter

logger = get_logger(__name__)

class UsersSCD2Pipeline:
    """
    Silver layer pipeline for Users dimension.
    Processes CDC events from bronze_mysql_cdc_raw and maintains an SCD Type 2 table.
    Ensures idempotency, replay-safety, and exactly-once processing using Delta MERGE.
    """
    def __init__(self, spark: SparkSession, source_table_path: str, target_table_path: str, checkpoint_path: str):
        self.spark = spark
        self.source_table_path = source_table_path
        self.target_table_path = target_table_path
        self.checkpoint_path = checkpoint_path

    def _get_after_payload_schema(self) -> StructType:
        """Defines the schema of the 'after' JSON payload from Debezium CDC."""
        return StructType([
            StructField("user_id", StringType(), True),
            StructField("email", StringType(), True),
            StructField("age", IntegerType(), True),
            StructField("gender", StringType(), True),
            StructField("region", StringType(), True),
            StructField("loyalty_tier", StringType(), True)
        ])

    def read_bronze_stream(self) -> DataFrame:
        """Reads the raw CDC data as a stream from the Bronze Delta table."""
        logger.info(f"Reading stream from Bronze table: {self.source_table_path}")
        return self.spark.readStream \
            .format("delta") \
            .load(self.source_table_path) \
            .filter(F.col("source_table") == 'users')

    def derive_age_bucket(self, age_col):
        """Helper to derive age_bucket from age."""
        return F.when(age_col < 18, "<18") \
                .when((age_col >= 18) & (age_col <= 24), "18-24") \
                .when((age_col >= 25) & (age_col <= 34), "25-34") \
                .when((age_col >= 35) & (age_col <= 44), "35-44") \
                .when((age_col >= 45) & (age_col <= 54), "45-54") \
                .otherwise("55+")

    def prepare_microbatch(self, batch_df: DataFrame) -> DataFrame:
        """
        Parses the after payload, derives age_bucket, and deduplicates the micro-batch
        to keep only the latest change per user_id to avoid multiple merges per key in a single batch.
        """
        schema = self._get_after_payload_schema()
        
        # Parse payload and extract fields
        parsed_df = batch_df.filter(F.col("after").isNotNull()) \
            .withColumn("parsed", F.from_json(F.col("after"), schema)) \
            .select(
                F.col("parsed.user_id"),
                F.col("parsed.email"),
                self.derive_age_bucket(F.col("parsed.age")).alias("age_bucket"),
                F.col("parsed.gender"),
                F.col("parsed.region"),
                F.col("parsed.loyalty_tier"),
                F.col("ts_ms").alias("source_event_ts"), # Using source CDC ts_ms
                F.col("op")
            )

        # Deduplicate micro-batch: keep the latest operation per user_id based on source_event_ts
        window_spec = Window.partitionBy("user_id").orderBy(F.col("source_event_ts").desc())
        dedup_df = parsed_df.withColumn("rank", F.row_number().over(window_spec)) \
            .filter(F.col("rank") == 1) \
            .drop("rank")
            
        return dedup_df

    def process_batch(self, batch_df: DataFrame, batch_id: int):
        """
        foreachBatch function to perform the SCD Type 2 MERGE operation.
        """
        if batch_df.isEmpty():
            return

        logger.info(f"Processing batch {batch_id} for Silver Users SCD2")
        
        # 1. Prepare and deduplicate the source records
        source_df = self.prepare_microbatch(batch_df)
        
        # If no valid records after filtering, exit
        if source_df.isEmpty():
            return
            
        # Ensure target table exists, if not, initialize it
        if not DeltaTable.isDeltaTable(self.spark, self.target_table_path):
            self._initialize_target_table(source_df)
            return

        target_table = DeltaTable.forPath(self.spark, self.target_table_path)
        
        # 2. To perform SCD2, we need a two-step merge pattern:
        # We need to update existing active records to closed, AND insert new active records.
        # We achieve this by unioning the source data: 
        # a) One set of rows for the UPDATE (closing old records). merge_key = user_id
        # b) One set of rows for the INSERT (new active records). merge_key = null
        
        # For record_version, we calculate it dynamically by checking current active records
        # in a distributed manner, or we use a timestamp proxy for versioning. 
        # To maintain simplicity and performance, we'll use a sequence derived from the target
        # or just fallback to unix timestamp if no sequential requirement.
        # Here we just use a subquery/join to get the current version and increment it.
        
        target_active_df = target_table.toDF().filter(F.col("is_current") == True).select("user_id", "record_version")
        
        enriched_source_df = source_df.join(target_active_df, "user_id", "left_outer") \
            .withColumn("next_version", F.coalesce(F.col("record_version") + 1, F.lit(1))) \
            .drop("record_version")

        # Create Staged Updates DataFrame
        # For closing existing records: mergeKey = user_id
        close_records = enriched_source_df.withColumn("mergeKey", F.col("user_id"))
        
        # For inserting new records: mergeKey = null
        insert_records = enriched_source_df.withColumn("mergeKey", F.lit(None).cast(StringType()))
        
        staged_updates = close_records.unionByName(insert_records)

        # 3. Execute Delta MERGE
        target_table.alias("t").merge(
            staged_updates.alias("s"),
            "t.user_id = s.mergeKey"
        ).whenMatchedUpdate(
            condition="t.is_current = true AND t.source_event_ts < s.source_event_ts",
            set={
                "is_current": F.lit(False),
                "effective_to_ts": "s.source_event_ts"
            }
        ).whenNotMatchedInsert(
            condition="s.op != 'd'", # Don't insert a new active record if it's a delete operation
            values={
                "user_id": "s.user_id",
                "email": "s.email",
                "age_bucket": "s.age_bucket",
                "gender": "s.gender",
                "region": "s.region",
                "loyalty_tier": "s.loyalty_tier",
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
            "user_id", "email", "age_bucket", "gender", "region", "loyalty_tier",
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
            query_name="silver_users_scd2"
        )
