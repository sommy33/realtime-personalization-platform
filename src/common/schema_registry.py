"""
Schema Registry utility.
Maintains centralized schemas for all streams to ensure contract adherence.
"""
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, IntegerType, BinaryType

class SchemaRegistry:
    @staticmethod
    def get_debezium_envelope_schema() -> StructType:
        """
        Returns the expected schema for a Debezium CDC event payload.
        """
        return StructType([
            StructField("before", StringType(), True),
            StructField("after", StringType(), True),
            StructField("source", StructType([
                StructField("version", StringType(), True),
                StructField("connector", StringType(), True),
                StructField("name", StringType(), True),
                StructField("ts_ms", LongType(), True),
                StructField("snapshot", StringType(), True),
                StructField("db", StringType(), True),
                StructField("sequence", StringType(), True),
                StructField("table", StringType(), True),
                StructField("server_id", LongType(), True),
                StructField("gtid", StringType(), True),
                StructField("file", StringType(), True),
                StructField("pos", LongType(), True),
                StructField("row", IntegerType(), True),
                StructField("thread", LongType(), True),
                StructField("query", StringType(), True)
            ]), True),
            StructField("op", StringType(), True),
            StructField("ts_ms", LongType(), True),
            StructField("transaction", StringType(), True)
        ])
    
    @staticmethod
    def get_eventhub_raw_schema() -> StructType:
        """
        Returns the raw Event Hub / Kafka payload schema.
        """
        return StructType([
            StructField("key", BinaryType(), True),
            StructField("value", BinaryType(), True),
            StructField("topic", StringType(), True),
            StructField("partition", IntegerType(), True),
            StructField("offset", LongType(), True),
            StructField("timestamp", TimestampType(), True),
            StructField("timestampType", IntegerType(), True)
        ])

# Example usage:
# schema = SchemaRegistry.get_debezium_envelope_schema()
