import time
from monitoring.stream_metrics import report_stream_progress

from pyspark.sql import SparkSession
from streaming.consumer import read_kafka_stream
from streaming.validation import parse_events, validate_events
from streaming.transformations import (
    deduplicate_events,
    enrich_events
)


def main():

    spark = (
        SparkSession.builder
        .appName("FraudShieldStreaming")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka_stream(spark)

    parsed = parse_events(raw)

    validated = validate_events(parsed)

    valid = validated.filter("is_valid = true")

    deduplicated = deduplicate_events(valid)

    enriched = enrich_events(spark, deduplicated)

    query = (
        enriched.select(
            "topic",
            "record_id",
            "user_id",
            "amount",
            "event",
            "kyc_city",
            "merchant_category",
            "city_mismatch",
            "event_time"
        )
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("numRows", 5)
        .option(
            "checkpointLocation",
            "/app/checkpoints/stream_etl_v1"
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("FraudShield Stream ETL started", flush=True)

    last_batch = -1

    try:

        while query.isActive:

            progress = query.lastProgress

            if progress and progress["batchId"] != last_batch:

                last_batch = progress["batchId"]

                try:
                    report_stream_progress(progress)
                except Exception as error:
                    print("Stream telemetry error:", error)

                print(
                    f"Batch: {last_batch} | "
                    f"Input rows: {progress['numInputRows']} | "
                    f"Processed EPS: "
                    f"{progress['processedRowsPerSecond']:.2f}",
                    flush=True
                )

            time.sleep(2)

        query.awaitTermination()

    finally:

        query.stop()
        spark.stop()


if __name__ == "__main__":
    main()

