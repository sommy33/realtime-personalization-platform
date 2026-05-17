import pytest
import json
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, LongType
from delta.tables import DeltaTable
from src.silver.orders_pipeline import OrdersPipeline

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestOrdersPipeline") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .master("local[2]") \
        .getOrCreate()

@pytest.fixture
def temp_dirs(tmp_path):
    return {
        "source": str(tmp_path / "bronze_mysql_cdc_raw"),
        "target": str(tmp_path / "silver_orders"),
        "checkpoint": str(tmp_path / "checkpoint")
    }

def test_orders_pipeline_latest_state_merge(spark, temp_dirs):
    """
    Test that the OrdersPipeline correctly processes CDC events, deduplicates micro-batches,
    and updates the target Delta table idempotently, preferring the latest event.
    """
    # 1. Create Mock Bronze Data
    bronze_schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("source_table", StringType(), True),
        StructField("op", StringType(), True),
        StructField("after", StringType(), True),
        StructField("before", StringType(), True),
        StructField("ts_ms", LongType(), True)
    ])
    
    # Event 1: Order Created
    after_payload_1 = json.dumps({
        "order_id": "O100", "user_id": "U1", "order_status": "CREATED", 
        "payment_status": "PENDING", "shipment_status": "PENDING",
        "total_amount": 100.0, "discount_amount": 0.0, "tax_amount": 10.0, "final_amount": 110.0,
        "currency": "USD", "order_created_ts": 1000, "order_updated_ts": 1000
    })
    
    # Event 2: Order Paid (later timestamp)
    after_payload_2 = json.dumps({
        "order_id": "O100", "user_id": "U1", "order_status": "PAID", 
        "payment_status": "PAID", "shipment_status": "PENDING",
        "total_amount": 100.0, "discount_amount": 0.0, "tax_amount": 10.0, "final_amount": 110.0,
        "currency": "USD", "order_created_ts": 1000, "order_updated_ts": 2000
    })

    # Event 3: Different Order Created
    after_payload_3 = json.dumps({
        "order_id": "O101", "user_id": "U2", "order_status": "CREATED", 
        "payment_status": "PENDING", "shipment_status": "PENDING",
        "total_amount": 50.0, "discount_amount": 0.0, "tax_amount": 5.0, "final_amount": 55.0,
        "currency": "USD", "order_created_ts": 1500, "order_updated_ts": 1500
    })

    bronze_data = [
        ("evt1", "orders", "c", after_payload_1, None, 1000),
        ("evt2", "orders", "u", after_payload_2, None, 2000),
        ("evt3", "orders", "c", after_payload_3, None, 1500),
        ("evt4", "other_table", "c", "{}", None, 1600)  # Should be filtered out
    ]
    
    bronze_df = spark.createDataFrame(bronze_data, schema=bronze_schema)
    
    # Write to temp bronze path
    bronze_df.write.format("delta").mode("overwrite").save(temp_dirs["source"])
    
    # Initialize Pipeline
    pipeline = OrdersPipeline(
        spark=spark,
        source_table_path=temp_dirs["source"],
        target_table_path=temp_dirs["target"],
        checkpoint_path=temp_dirs["checkpoint"]
    )
    
    # Instead of running the stream, simulate processing the batch
    source_df = spark.read.format("delta").load(temp_dirs["source"]).filter(bronze_df.source_table == "orders")
    pipeline.process_batch(source_df, batch_id=1)
    
    # 2. Verify Output
    target_table = DeltaTable.forPath(spark, temp_dirs["target"])
    result_df = target_table.toDF().orderBy("order_id").collect()
    
    assert len(result_df) == 2
    
    # Check O100 (should have the updated PAID status due to deduplication / merge)
    o100 = next(r for r in result_df if r["order_id"] == "O100")
    assert o100["order_status"] == "PAID"
    assert o100["payment_status"] == "PAID"
    assert o100["source_event_ts"] == 2000
    
    # Check O101
    o101 = next(r for r in result_df if r["order_id"] == "O101")
    assert o101["order_status"] == "CREATED"
    
    # 3. Simulate Late Arriving Event (Should not override newer state)
    late_payload = json.dumps({
        "order_id": "O100", "user_id": "U1", "order_status": "PROCESSING", 
        "payment_status": "PENDING", "shipment_status": "PENDING",
        "total_amount": 100.0, "discount_amount": 0.0, "tax_amount": 10.0, "final_amount": 110.0,
        "currency": "USD", "order_created_ts": 1000, "order_updated_ts": 1500
    })
    late_data = [("evt_late", "orders", "u", late_payload, None, 1500)]
    late_df = spark.createDataFrame(late_data, schema=bronze_schema)
    
    pipeline.process_batch(late_df, batch_id=2)
    
    result_df_2 = DeltaTable.forPath(spark, temp_dirs["target"]).toDF().collect()
    o100_updated = next(r for r in result_df_2 if r["order_id"] == "O100")
    
    # Order status should remain PAID because 2000 > 1500
    assert o100_updated["order_status"] == "PAID"
    
    # 4. Simulate Delete Event
    del_payload = json.dumps({
        "order_id": "O101", "user_id": "U2", "order_status": "CANCELLED", 
        "payment_status": "PENDING", "shipment_status": "PENDING",
        "total_amount": 50.0, "discount_amount": 0.0, "tax_amount": 5.0, "final_amount": 55.0,
        "currency": "USD", "order_created_ts": 1500, "order_updated_ts": 2500
    })
    del_data = [("evt_del", "orders", "d", None, del_payload, 2500)]
    del_df = spark.createDataFrame(del_data, schema=bronze_schema)
    
    pipeline.process_batch(del_df, batch_id=3)
    
    result_df_3 = DeltaTable.forPath(spark, temp_dirs["target"]).toDF().collect()
    o101_deleted = next(r for r in result_df_3 if r["order_id"] == "O101")
    
    # The pipeline should update status to CANCELLED for 'd' operations
    assert o101_deleted["order_status"] == "CANCELLED"
