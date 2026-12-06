from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# Contract of the JSON payload on the `card-transactions` topic.
# event_time stays a string here so that unparseable timestamps can be quarantined
# instead of silently turning into nulls.
TRANSACTION_EVENT = StructType([
    StructField("schema_version", IntegerType()),
    StructField("txn_id", StringType()),
    StructField("card_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("merchant_name", StringType()),
    StructField("merchant_category", StringType()),
    StructField("amount", DoubleType()),
    StructField("currency", StringType()),
    StructField("channel", StringType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("event_time", StringType()),
    StructField("_corrupt_record", StringType()),
])
