import pytest
import json
from pyspark.sql import SparkSession
from src.bronze.ingest_clickstream import ClickstreamIngester
from src.bronze.dlq_handler import DLQHandler

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestClickstream") \
        .master("local[2]") \
        .getOrCreate()

def test_clickstream_process(spark, tmp_path):
    table_path = str(tmp_path / "cs_table")
    checkpoint_path = str(tmp_path / "cs_checkpoint")
    dlq_table_path = str(tmp_path / "dlq_table")
    dlq_checkpoint = str(tmp_path / "dlq_checkpoint")

    dlq_handler = DLQHandler(dlq_table_path, dlq_checkpoint)
    
    ingester = ClickstreamIngester(
        spark=spark,
        kafka_config={},
        table_path=table_path,
        checkpoint_path=checkpoint_path,
        dlq_handler=dlq_handler
    )

    valid_event = json.dumps({
        "event_id": "c1",
        "event_type": "click",
        "user_id": "u1",
        "item_id": "i1"
    })

    invalid_event = json.dumps({
        "user_id": "u1" # Missing event_id and event_type
    })

    from pyspark.sql import Row
    df = spark.createDataFrame([
        Row(value=valid_event.encode('utf-8')),
        Row(value=invalid_event.encode('utf-8'))
    ])
    
    from pyspark.sql import functions as F
    parsed_df = df.select(
        F.col("value").cast("string").alias("raw_payload")
    ).withColumn(
        "parsed", F.from_json(F.col("raw_payload"), ingester.schema)
    )

    is_valid_expr = F.col("parsed.event_id").isNotNull() & F.col("parsed.event_type").isNotNull()
    valid_df, invalid_df = ingester.dlq_handler.filter_and_route(parsed_df, is_valid_expr)

    assert valid_df.count() == 1
    assert valid_df.first()["parsed"]["event_id"] == "c1"

    assert invalid_df.count() == 1
    assert invalid_df.first()["parsed"]["event_id"] is None
