import time
import json
import math

from streaming.feature_engineering import process_event
from streaming.scoring import score_transaction
from monitoring.metrics import client, METRICS_KEY


def percentile95(values):

    if not values:
        return 0

    values = sorted(values)

    index = max(0, math.ceil(len(values) * 0.95) - 1)

    return round(values[index], 3)


def process_batch(batch_df, batch_id):

    started = time.monotonic()

    batch_df.persist()

    try:

        rows = batch_df.count()

        if rows == 0:
            return

        batch_df.write.mode("overwrite").parquet(
            f"/app/data/landing/events/batch_{batch_id}"
        )

        features = []
        decisions = []
        ai_latencies = []

        for row in batch_df.orderBy(
            "event_time", "topic", "record_id"
        ).toLocalIterator():

            event = row.asDict()

            result = process_event(event)

            if result is None:
                continue

            features.append(result)

            decision = score_transaction(
                result, event
            )

            decisions.append(decision)

            ai_latencies.append(
                decision["ai_latency_ms"]
            )

            payload = json.dumps(decision)

            pipe = client.pipeline()

            pipe.set(
                f"fraudshield:decision:{decision['txn_id']}",
                payload,
                ex=86400
            )

            pipe.lpush(
                "fraudshield:recent_decisions",
                payload
            )

            pipe.ltrim(
                "fraudshield:recent_decisions",
                0, 499
            )

            if decision["decision"] != "APPROVE":

                pipe.lpush(
                    "fraudshield:alerts",
                    payload
                )

                pipe.ltrim(
                    "fraudshield:alerts",
                    0, 499
                )

            pipe.publish(
                "fraudshield:live",
                payload
            )

            pipe.execute()

        if features:

            batch_df.sparkSession.createDataFrame(
                features
            ).write.mode("overwrite").parquet(
                f"/app/data/landing/features/batch_{batch_id}"
            )

        if decisions:

            json_records = [
                json.dumps(item)
                for item in decisions
            ]

            decision_df = (
                batch_df.sparkSession.read.json(
                    batch_df.sparkSession.sparkContext
                    .parallelize(json_records)
                )
            )

            decision_df.write.mode("overwrite").parquet(
                f"/app/data/landing/decisions/batch_{batch_id}"
            )

        elapsed = max(
            time.monotonic() - started, 0.001
        )

        metrics = {
            "stream_eps": round(rows / elapsed, 2),
            "hot_writes_ps": round(
                len(features) / elapsed, 2
            ),
            "ai_scored_ps": round(
                len(decisions) / elapsed, 2
            ),
            "ai_p95_ms": percentile95(ai_latencies),
            "stream_updated_at": time.time(),
            "ai_updated_at": time.time()
        }

        client.hset(
            METRICS_KEY,
            mapping=metrics
        )

        client.eval(
            """
            if redis.call('SADD', KEYS[1], ARGV[1]) == 1 then
                redis.call(
                    'HINCRBY', KEYS[2],
                    'processed_total', ARGV[2]
                )
                redis.call(
                    'HINCRBY', KEYS[2],
                    'ai_scored_total', ARGV[3]
                )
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
            f"BATCH {batch_id} | "
            f"Events: {rows} | "
            f"AI scored: {len(decisions)} | "
            f"AI P95: {metrics['ai_p95_ms']} ms",
            flush=True
        )

        print("AI TELEMETRY:", metrics, flush=True)

    finally:

        batch_df.unpersist()
