import pytest
import json
from pyspark.sql import SparkSession
from src.bronze.ingest_mysql_cdc import MySQLCDCStreamIngester
from src.bronze.dlq_handler import DLQHandler

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestMySQLCDC") \
        .master("local[2]") \
        .getOrCreate()

def test_mysql_cdc_process(spark, tmp_path):
    table_path = str(tmp_path / "cdc_table")
    checkpoint_path = str(tmp_path / "cdc_checkpoint")
    dlq_table_path = str(tmp_path / "dlq_table")
    dlq_checkpoint = str(tmp_path / "dlq_checkpoint")

    dlq_handler = DLQHandler(dlq_table_path, dlq_checkpoint)
    
    ingester = MySQLCDCStreamIngester(
        spark=spark,
        kafka_config={},
        table_path=table_path,
        checkpoint_path=checkpoint_path,
        dlq_handler=dlq_handler
    )

    # Mock streaming dataframe
    # Testing logic without actually streaming to Delta in unit tests can be tricky, 
    # but we can test the transformation on batch data by mocking the df
    valid_event = json.dumps({
        "event_id": "e1",
        "source_db": "db1",
        "source_table": "users",
        "op": "c",
        "after": "{\"id\":1}",
        "ts_ms": 1620000000000
    })

    invalid_event = json.dumps({
        "source_db": "db1" # Missing event_id
    })

    # create a mock batch df simulating the kafka value column
    from pyspark.sql import Row
    df = spark.createDataFrame([
        Row(value=valid_event.encode('utf-8')),
        Row(value=invalid_event.encode('utf-8'))
    ])

    # We will test the process logic on a batch DF instead of starting a stream
    # Extract the logic inside process_and_write up to writeStream
    
    from pyspark.sql import functions as F
    parsed_df = df.select(
        F.col("value").cast("string").alias("raw_payload")
    ).withColumn(
        "parsed", F.from_json(F.col("raw_payload"), ingester.schema)
    )

    is_valid_expr = F.col("parsed.event_id").isNotNull()
    valid_df, invalid_df = ingester.dlq_handler.filter_and_route(parsed_df, is_valid_expr)

    assert valid_df.count() == 1
    assert valid_df.first()["parsed"]["event_id"] == "e1"

    assert invalid_df.count() == 1
    assert invalid_df.first()["parsed"]["event_id"] is None
