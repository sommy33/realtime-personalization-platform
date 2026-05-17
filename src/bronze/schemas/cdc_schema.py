from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
    MapType,
    IntegerType
)

def get_cdc_schema() -> StructType:
    """
    Returns the explicitly defined schema for MySQL CDC events.
    This schema handles the raw parsed structure before it's flattened
    into the bronze_mysql_cdc_raw table.
    """
    return StructType([
        StructField("event_id", StringType(), True),
        StructField("source_db", StringType(), True),
        StructField("source_table", StringType(), True),
        StructField("op", StringType(), True), # c, u, d, r
        StructField("before", StringType(), True), # stringified JSON payload
        StructField("after", StringType(), True), # stringified JSON payload
        StructField("ts_ms", LongType(), True), # source timestamp
        StructField("binlog_file", StringType(), True),
        StructField("binlog_pos", LongType(), True),
        StructField("transaction_id", StringType(), True),
        StructField("schema_version", StringType(), True),
        StructField("connector_offset", StringType(), True)
    ])
