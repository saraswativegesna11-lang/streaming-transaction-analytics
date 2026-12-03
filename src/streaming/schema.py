from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

TRANSACTION_EVENT = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("account_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("merchant_category", StringType(), True),
        StructField("country", StringType(), True),
        StructField("event_time", TimestampType(), True),
    ]
)
