import pytest
import json
from pyspark.sql import SparkSession
from src.silver.users_scd2 import UsersSCD2Pipeline
from delta.tables import DeltaTable
from pyspark.sql import functions as F

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestUsersSCD2") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def test_users_scd2_pipeline(spark, tmp_path):
    bronze_path = str(tmp_path / "bronze_users")
    silver_path = str(tmp_path / "silver_users")
    checkpoint_path = str(tmp_path / "silver_checkpoint")

    pipeline = UsersSCD2Pipeline(spark, bronze_path, silver_path, checkpoint_path)

    # 1. Insert Initial Record
    initial_event = {
        "source_table": "users",
        "op": "c",
        "ts_ms": 1000,
        "after": json.dumps({
            "user_id": "u1",
            "email": "u1@example.com",
            "age": 30,
            "gender": "M",
            "region": "US",
            "loyalty_tier": "Bronze"
        })
    }

    from pyspark.sql import Row
    df1 = spark.createDataFrame([Row(**initial_event)])
    pipeline.process_batch(df1, 0)

    # Validate target creation and insert
    target_df = spark.read.format("delta").load(silver_path)
    assert target_df.count() == 1
    row1 = target_df.first()
    assert row1["is_current"] == True
    assert row1["age_bucket"] == "25-34"
    assert row1["record_version"] == 1

    # 2. Update Record
    update_event = {
        "source_table": "users",
        "op": "u",
        "ts_ms": 2000,
        "after": json.dumps({
            "user_id": "u1",
            "email": "u1@example.com",
            "age": 30,
            "gender": "M",
            "region": "US",
            "loyalty_tier": "Silver" # Tier upgraded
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
    assert rows[0]["loyalty_tier"] == "Bronze"

    # New record should be active
    assert rows[1]["is_current"] == True
    assert rows[1]["effective_to_ts"] is None
    assert rows[1]["loyalty_tier"] == "Silver"
    assert rows[1]["record_version"] == 2

    # 3. Test Idempotency / Replay-Safety
    # Re-process the exact same update_event
    pipeline.process_batch(df2, 2)
    
    target_df_replay = spark.read.format("delta").load(silver_path)
    # The count should still be 2, because the source_event_ts is not greater than the target
    assert target_df_replay.count() == 2
