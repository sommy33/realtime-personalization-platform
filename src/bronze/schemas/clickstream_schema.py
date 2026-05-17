from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType
)

def get_clickstream_schema() -> StructType:
    """
    Returns the explicitly defined schema for clickstream events.
    This is used to parse the raw JSON payload arriving from Kafka/EventHub.
    """
    return StructType([
        StructField("event_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("anonymous_id", StringType(), True),
        StructField("session_hint", StringType(), True),
        StructField("item_id", StringType(), True),
        StructField("page_url", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField("device", StringType(), True),
        StructField("event_ts", LongType(), True), # Epoch millis
        StructField("schema_version", StringType(), True)
    ])
