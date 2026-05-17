import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from src.bronze.dlq_handler import DLQHandler

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestDLQHandler") \
        .master("local[2]") \
        .getOrCreate()

def test_filter_and_route(spark):
    schema = StructType([
        StructField("id", StringType(), True),
        StructField("payload", StringType(), True)
    ])
    
    data = [
        ("1", "valid payload"),
        (None, "invalid payload - missing id")
    ]
    
    df = spark.createDataFrame(data, schema)
    
    dlq_handler = DLQHandler("/tmp/test_dlq", "/tmp/test_checkpoints")
    
    from pyspark.sql import functions as F
    condition = F.col("id").isNotNull()
    
    valid_df, invalid_df = dlq_handler.filter_and_route(df, condition)
    
    assert valid_df.count() == 1
    assert valid_df.first()["id"] == "1"
    
    assert invalid_df.count() == 1
    assert invalid_df.first()["payload"] == "invalid payload - missing id"
