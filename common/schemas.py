from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


USER_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), nullable=False),
        StructField("user_id", IntegerType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("page", StringType(), nullable=True),
        StructField("device", StringType(), nullable=True),
        StructField("ip_address", StringType(), nullable=True),
        StructField("event_ts", StringType(), nullable=False),
        StructField("amount", DoubleType(), nullable=True),
    ]
)
