from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType, IntegerType
)

EVENT_SCHEMA = StructType([
    StructField("txn_id", StringType()),
    StructField("event_id", StringType()),
    StructField("payer_vpa", StringType()),
    StructField("payee_vpa", StringType()),
    StructField("user_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("device_id", StringType()),
    StructField("ip_city", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("channel", StringType()),
    StructField("event", StringType()),
    StructField("timestamp", StringType()),
    StructField("is_fraud", IntegerType()),
    StructField("fraud_scenario", StringType())
])


def parse_events(df):

    return (
        df.withColumn("data", F.from_json("payload", EVENT_SCHEMA))
        .select(
            "kafka_key", "topic", "partition",
            "offset", "ingestion_time", "payload",
            "data.*"
        )
        .withColumn(
            "event_time",
            F.to_timestamp("timestamp")
        )
        .withColumn(
            "record_id",
            F.when(
                F.col("topic") == "upi_txn",
                F.col("txn_id")
            ).otherwise(F.col("event_id"))
        )
        .withColumn(
            "user_id",
            F.when(
                F.col("topic") == "upi_txn",
                F.split("payer_vpa", "@").getItem(0)
            ).otherwise(F.col("user_id"))
        )
    )


def validate_events(df):

    common_valid = (
        F.col("event_time").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("device_id").isNotNull()
        & F.col("record_id").isNotNull()
    )

    transaction_valid = (
        F.col("payer_vpa").isNotNull()
        & F.col("payee_vpa").isNotNull()
        & (F.col("amount") > 0)
        & F.col("lat").between(-90, 90)
        & F.col("lon").between(-180, 180)
        & F.col("channel").isin("app", "QR", "collect")
    )

    app_event_valid = F.col("event").isin(
        "login", "OTP_fail", "SIM_change",
        "new_device", "password_reset"
    )

    valid = common_valid & (
        ((F.col("topic") == "upi_txn") & transaction_valid)
        | ((F.col("topic") == "app_event") & app_event_valid)
    )

    return df.withColumn(
        "is_valid",
        F.coalesce(valid, F.lit(False))
    )
