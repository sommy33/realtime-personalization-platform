import pytest
from pyspark.sql import SparkSession
from pyspark.sql import Row
from src.silver.user_item_events import UserItemEventsPipeline

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder \
        .appName("TestUserItemEvents") \
        .master("local[2]") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

def test_interaction_normalization_and_scoring(spark, tmp_path):
    click_path = str(tmp_path / "silver_click_events")
    orders_path = str(tmp_path / "silver_orders")
    target_path = str(tmp_path / "silver_user_item_events")
    checkpoint_path = str(tmp_path / "silver_user_item_events_checkpoint")
    
    weights = {
        "product_view": 1,
        "product_click": 2,
        "add_to_cart": 5,
        "purchase": 10,
        "wishlist_add": 3
    }

    pipeline = UserItemEventsPipeline(spark, click_path, orders_path, target_path, checkpoint_path, weights)

    events = [
        Row(event_id="1", user_id="u1", anonymous_id=None, session_hint="s1", item_id="i1", category_id="c1", event_type="product_view", event_ts=1000, event_date=None, device_type="mobile", platform="web"),
        Row(event_id="2", user_id="u1", anonymous_id=None, session_hint="s1", item_id="i1", category_id="c1", event_type="add_to_cart", event_ts=2000, event_date=None, device_type="mobile", platform="web"),
        Row(event_id="3", user_id="u1", anonymous_id=None, session_hint="s1", item_id="i1", category_id="c1", event_type="purchase", event_ts=3000, event_date=None, device_type="mobile", platform="web"),
        Row(event_id="4", user_id="u1", anonymous_id=None, session_hint="s1", item_id=None, category_id="c1", event_type="generic_page_view", event_ts=4000, event_date=None, device_type="mobile", platform="web"), # Should be filtered out
        Row(event_id="2", user_id="u1", anonymous_id=None, session_hint="s1", item_id="i1", category_id="c1", event_type="add_to_cart", event_ts=2000, event_date=None, device_type="mobile", platform="web") # Duplicate
    ]
    
    df = spark.createDataFrame(events)
    
    # Process
    processed_df = pipeline.process_stream(df)
    
    # Run query
    query = processed_df.writeStream \
        .format("memory") \
        .queryName("test_user_item_events") \
        .outputMode("append") \
        .start()
        
    query.processAllAvailable()
    
    result_df = spark.sql("select * from test_user_item_events")
    
    # Should be 3 distinct item interactions (view, cart, purchase). The generic page view and duplicate cart are ignored/dropped.
    assert result_df.count() == 3
    
    rows = result_df.collect()
    
    # Validate weights and mappings
    for r in rows:
        assert r["item_id"] == "i1"
        assert r["source_event_id"] in ["1", "2", "3"]
        if r["interaction_type"] == "PRODUCT_VIEW":
            assert r["interaction_weight"] == 1
        elif r["interaction_type"] == "ADD_TO_CART":
            assert r["interaction_weight"] == 5
        elif r["interaction_type"] == "PURCHASE":
            assert r["interaction_weight"] == 10
        else:
            pytest.fail("Unexpected interaction type")

    query.stop()
