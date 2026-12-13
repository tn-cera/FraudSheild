from pyspark.sql import functions as F


def deduplicate_events(df):

    return (
        df.withWatermark("event_time", "10 minutes")
        .dropDuplicatesWithinWatermark(
            ["topic", "record_id"]
        )
    )


def enrich_events(spark, df):

    customers = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv("/app/data/reference/customers.csv")
        .select(
            "user_id",
            "age_band",
            F.col("city").alias("kyc_city"),
            "account_age_days"
        )
    )

    merchants = (
        spark.read
        .option("header", True)
        .csv("/app/data/reference/merchants.csv")
        .select(
            "payee_vpa",
            F.col("category").alias("merchant_category")
        )
    )

    return (
        df.join(
            F.broadcast(customers),
            "user_id",
            "left"
        )
        .join(
            F.broadcast(merchants),
            "payee_vpa",
            "left"
        )
        .withColumn(
            "city_mismatch",
            F.when(
                F.col("ip_city") != F.col("kyc_city"),
                1
            ).otherwise(0)
        )
    )
