import pytest
import json
from pyspark.sql import SparkSession
from pyspark.sql import Row
from src.silver.clickstream_cleaning import ClickstreamCleaningPipeline

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestClickstreamCleaning") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def test_clickstream_deduplication_and_watermark(spark, tmp_path):
    bronze_path = str(tmp_path / "bronze_clickstream")
    silver_path = str(tmp_path / "silver_clickstream")
    checkpoint_path = str(tmp_path / "silver_clickstream_checkpoint")

    pipeline = ClickstreamCleaningPipeline(spark, bronze_path, silver_path, checkpoint_path, watermark_delay="10 minutes")

    # Create batch of events with duplicates
    events = [
        Row(
            event_ts=1620000000000, 
            raw_payload=json.dumps({"event_id": "e1", "user_id": "u1", "event_type": "view"})
        ),
        Row(
            event_ts=1620000000000, 
            raw_payload=json.dumps({"event_id": "e1", "user_id": "u1", "event_type": "view"}) # Duplicate
        ),
        Row(
            event_ts=1620000000000, 
            raw_payload=json.dumps({"event_id": "e2", "user_id": None, "event_type": "click"}) # Anonymous
        )
    ]
    
    df = spark.createDataFrame(events)
    
    # Process batch
    processed_df = pipeline.process_stream(df)
    
    # We can't easily test streaming watermarks in a static unit test without starting a stream.
    # But we can test that the static transformations and deduplication logic works correctly.
    
    # Run the query in micro-batch to simulate
    # For structured streaming tests, we can start a memory sink
    query = processed_df.writeStream \
        .format("memory") \
        .queryName("test_clickstream") \
        .outputMode("append") \
        .start()
        
    query.processAllAvailable()
    
    result_df = spark.sql("select * from test_clickstream")
    
    assert result_df.count() == 2 # 1 duplicate dropped
    
    # Validate parsed fields
    e1 = result_df.filter("event_id = 'e1'").first()
    assert e1["is_logged_in"] == True
    assert e1["event_hour"] is not None
    assert e1["event_date"] is not None
    
    e2 = result_df.filter("event_id = 'e2'").first()
    assert e2["is_logged_in"] == False # user_id was None

    query.stop()
