import pytest
import json
from pyspark.sql import SparkSession
from src.silver.products_scd2 import ProductsSCD2Pipeline
from delta.tables import DeltaTable

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestProductsSCD2") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def test_products_scd2_pipeline(spark, tmp_path):
    bronze_path = str(tmp_path / "bronze_products")
    silver_path = str(tmp_path / "silver_products")
    checkpoint_path = str(tmp_path / "silver_products_checkpoint")

    pipeline = ProductsSCD2Pipeline(spark, bronze_path, silver_path, checkpoint_path)

    # 1. Insert Initial Record
    initial_event = {
        "source_table": "products",
        "op": "c",
        "ts_ms": 1000,
        "after": json.dumps({
            "item_id": "p1",
            "category_id": "c1",
            "brand_id": "b1",
            "price": 300.0, # LOW bucket
            "is_active": True
        })
    }

    from pyspark.sql import Row
    df1 = spark.createDataFrame([Row(**initial_event)])
    pipeline.process_batch(df1, 0)

    target_df = spark.read.format("delta").load(silver_path)
    assert target_df.count() == 1
    row1 = target_df.first()
    assert row1["is_current"] == True
    assert row1["price_bucket"] == "LOW"
    assert row1["record_version"] == 1

    # 2. Update Record (Price Change)
    update_event = {
        "source_table": "products",
        "op": "u",
        "ts_ms": 2000,
        "after": json.dumps({
            "item_id": "p1",
            "category_id": "c1",
            "brand_id": "b1",
            "price": 1600.0, # HIGH bucket
            "is_active": True
        })
    }
    
    df2 = spark.createDataFrame([Row(**update_event)])
    pipeline.process_batch(df2, 1)

    target_df_updated = spark.read.format("delta").load(silver_path).orderBy("record_version")
    assert target_df_updated.count() == 2
    
    rows = target_df_updated.collect()
    # Old record should be closed
    assert rows[0]["is_current"] == False
    assert rows[0]["effective_to_ts"] == 2000
    assert rows[0]["price"] == 300.0

    # New record should be active
    assert rows[1]["is_current"] == True
    assert rows[1]["effective_to_ts"] is None
    assert rows[1]["price"] == 1600.0
    assert rows[1]["price_bucket"] == "HIGH"
    assert rows[1]["record_version"] == 2

    # 3. Test Replay Safety
    # Re-process the exact same update
    pipeline.process_batch(df2, 2)
    
    target_df_replay = spark.read.format("delta").load(silver_path)
    # The count should still be 2, because t.source_event_ts < s.source_event_ts prevents duplicate merges
    assert target_df_replay.count() == 2
