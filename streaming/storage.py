import time
import json
import math
import os

from confluent_kafka import Producer

from streaming.feature_engineering import process_event
from streaming.scoring import score_batch
from monitoring.metrics import client, METRICS_KEY

AI_BATCH_SIZE = 128

decision_producer = Producer({
    "bootstrap.servers": os.getenv(
        "KAFKA_INTERNAL_SERVERS",
        "kafka:29092"
    ),
    "enable.idempotence": True,
    "acks": "all",
    "linger.ms": 5,
    "compression.type": "lz4"
})


def percentile95(values):
    if not values:
        return 0
    values = sorted(values)
    return round(
        values[max(0, math.ceil(len(values)*0.95)-1)],
        3
    )


def publish_decisions(decisions):

    pipe = client.pipeline(transaction=False)
    delivery_errors = []

    for decision in decisions:

        payload = json.dumps(decision)
        txn_id = decision["txn_id"]

        def delivery_report(error, message):
            if error:
                delivery_errors.append(str(error))

        decision_producer.produce(
            "fraud_decisions",
            key=txn_id,
            value=payload,
            callback=delivery_report
        )

        if decision["decision"] != "APPROVE":
            decision_producer.produce(
                "fraud_alerts",
                key=txn_id,
                value=payload,
                callback=delivery_report
            )

        pipe.set(
            f"fraudshield:decision:{decision['txn_id']}",
            payload,
            ex=86400
        )

        pipe.lpush(
            "fraudshield:recent_decisions", payload
        )

        if decision["decision"] != "APPROVE":
            pipe.lpush("fraudshield:alerts", payload)

        pipe.publish("fraudshield:live", payload)

    pipe.ltrim("fraudshield:recent_decisions", 0, 499)
    pipe.ltrim("fraudshield:alerts", 0, 499)

    pipe.execute()
    remaining = decision_producer.flush(5)
    if remaining or delivery_errors:
        raise RuntimeError(
            f"Decision delivery failed: "
            f"{len(delivery_errors)} errors, "
            f"{remaining} pending"
        )


def process_batch(batch_df, batch_id):

    started = time.monotonic()
    batch_df.persist()

    try:

        events = batch_df.orderBy(
            "event_time", "topic", "record_id"
        ).collect()

        rows = len(events)

        if not rows:
            return

        features = []
        decisions = []
        pending = []

        for row in events:

            event = row.asDict()
            result = process_event(event)

            if result is None:
                continue

            features.append(result)
            pending.append((result, event))

            if len(pending) >= AI_BATCH_SIZE:

                scored = score_batch(pending)
                publish_decisions(scored)
                decisions.extend(scored)
                pending.clear()

        if pending:

            scored = score_batch(pending)
            publish_decisions(scored)
            decisions.extend(scored)

        batch_df.write.mode("overwrite").parquet(
            f"/app/data/landing/events/batch_{batch_id}"
        )

        spark = batch_df.sparkSession

        if features:

            spark.createDataFrame(features).write.mode(
                "overwrite"
            ).parquet(
                f"/app/data/landing/features/batch_{batch_id}"
            )

        if decisions:

            records = [json.dumps(d) for d in decisions]

            spark.read.json(
                spark.sparkContext.parallelize(records, 2)
            ).write.mode("overwrite").parquet(
                f"/app/data/landing/decisions/batch_{batch_id}"
            )

        elapsed = max(time.monotonic() - started, 0.001)

        metrics = {
            "stream_eps": round(rows / elapsed, 2),
            "hot_writes_ps": round(len(features)/elapsed, 2),
            "ai_scored_ps": round(len(decisions)/elapsed, 2),
            "ai_p95_ms": percentile95([
                d["ai_latency_ms"] for d in decisions
            ]),
            "stream_updated_at": time.time(),
            "ai_updated_at": time.time()
        }

        client.hset(METRICS_KEY, mapping=metrics)

        client.eval(
            """
            if redis.call('SADD', KEYS[1], ARGV[1]) == 1 then
                redis.call('HINCRBY', KEYS[2],
                    'processed_total', ARGV[2])
                redis.call('HINCRBY', KEYS[2],
                    'ai_scored_total', ARGV[3])
                return 1
            end
            return 0
            """,
            2,
            "fraudshield:completed_batches:v2",
            METRICS_KEY,
            str(batch_id),
            rows,
            len(decisions)
        )

        print(
            f"BATCH {batch_id} | Events: {rows} | "
            f"AI scored: {len(decisions)} | "
            f"Elapsed: {elapsed:.2f}s",
            flush=True
        )

        print("AI TELEMETRY:", metrics, flush=True)

    finally:
        batch_df.unpersist()
