import pytest
from pyspark.sql import SparkSession
from pyspark.sql import Row
from src.silver.sessionization import SessionizationPipeline

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestSessionization") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def test_sessionization_logic(spark, tmp_path):
    source_path = str(tmp_path / "silver_click_events")
    target_path = str(tmp_path / "silver_sessions")
    checkpoint_path = str(tmp_path / "silver_sessions_checkpoint")

    pipeline = SessionizationPipeline(spark, source_path, target_path, checkpoint_path, session_timeout="30 minutes", watermark_delay="30 minutes")

    # We mock events that span across session timeout boundaries.
    # For user1: 2 events within 10 mins (1 session)
    # For user2: 2 events with 40 min gap (2 sessions)
    
    events = [
        # User 1 - Session 1
        Row(event_id="1", user_id="u1", anonymous_id=None, event_ts=1620000000000, event_type="page_view", item_id="i1", category_id="c1", device_type="mobile", platform="web", is_logged_in=True),
        Row(event_id="2", user_id="u1", anonymous_id=None, event_ts=1620000600000, event_type="add_to_cart", item_id="i1", category_id="c1", device_type="mobile", platform="web", is_logged_in=True), # +10 mins
        
        # User 2 - Session 1
        Row(event_id="3", user_id=None, anonymous_id="a1", event_ts=1620000000000, event_type="product_view", item_id="i2", category_id="c2", device_type="desktop", platform="web", is_logged_in=False),
        # User 2 - Session 2 (+40 mins)
        Row(event_id="4", user_id=None, anonymous_id="a1", event_ts=1620002400000, event_type="purchase", item_id="i2", category_id="c2", device_type="desktop", platform="web", is_logged_in=False),
    ]
    
    df = spark.createDataFrame(events)
    
    processed_df = pipeline.process_stream(df)
    
    # Run the query in micro-batch
    query = processed_df.writeStream \
        .format("memory") \
        .queryName("test_sessions") \
        .outputMode("complete") \
        .start()
        
    query.processAllAvailable()
    
    result_df = spark.sql("select * from test_sessions")
    
    # We should have exactly 3 sessions: 1 for u1, 2 for u2
    assert result_df.count() == 3
    
    # Verify User 1 aggregations
    u1_session = result_df.filter("user_id = 'u1'").first()
    assert u1_session["total_events"] == 2
    assert u1_session["total_page_views"] == 1
    assert u1_session["total_cart_events"] == 1
    assert u1_session["session_duration_seconds"] == 600 # 10 mins
    
    # Verify User 2 aggregations (2 sessions)
    u2_sessions = result_df.filter("anonymous_id = 'a1'").orderBy("session_start_ts").collect()
    assert len(u2_sessions) == 2
    
    assert u2_sessions[0]["total_events"] == 1
    assert u2_sessions[0]["total_product_views"] == 1
    assert u2_sessions[0]["session_duration_seconds"] == 0 # Single event session
    
    assert u2_sessions[1]["total_events"] == 1
    assert u2_sessions[1]["total_purchase_events"] == 1

    query.stop()
