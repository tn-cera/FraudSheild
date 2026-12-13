import time

from pyspark.sql import SparkSession

from streaming.consumer import read_kafka_stream
from streaming.validation import parse_events, validate_events
from streaming.transformations import (
    deduplicate_events,
    enrich_events
)

from streaming.storage import process_batch
from monitoring.stream_metrics import report_stream_progress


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

    invalid = validated.filter("is_valid = false")
    valid = validated.filter("is_valid = true")

    deduplicated = deduplicate_events(valid)
    enriched = enrich_events(spark, deduplicated)

    quarantine_query = (
        invalid.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", "/app/data/quarantine/events")
        .option(
            "checkpointLocation",
            "/app/checkpoints/quarantine_v2"
        )
        .trigger(processingTime="15 seconds")
        .start()
    )

    query = (
        enriched.writeStream
        .foreachBatch(process_batch)
        .outputMode("append")
        .option(
            "checkpointLocation",
            "/app/checkpoints/stream_etl_v2"
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    print(
        "FraudShield ETL + Redis + Parquet started",
        flush=True
    )

    last_batch = -1

    try:

        while query.isActive and quarantine_query.isActive:

            progress = query.lastProgress

            if progress and progress["batchId"] != last_batch:

                last_batch = progress["batchId"]

                try:
                    report_stream_progress(progress)
                except Exception as error:
                    print("Telemetry error:", error)

            time.sleep(2)

        if not query.isActive:
            query.awaitTermination()

        if not quarantine_query.isActive:
            quarantine_query.awaitTermination()

    finally:

        query.stop()
        quarantine_query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
