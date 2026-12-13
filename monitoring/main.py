import os
import time
import json
from datetime import datetime, timezone

from dotenv import load_dotenv
from monitoring.metrics import get_metrics
from monitoring.kafka_metrics import KafkaMetrics
from monitoring.beacon import send_beacon

load_dotenv()

INTERVAL = int(os.getenv("SAARTHI_BEACON_INTERVAL", "10"))

REQUIRED_METRICS = (
    "sim_eps",
    "kafka_eps",
    "partitions",
    "stream_eps",
    "lag",
    "hot_writes_ps",
    "ai_scored_ps",
    "ai_p95_ms",
    "e2e_p95_ms",
    "ws_clients",
    "gold_rows",
    "dq_checks",
    "produced_total",
    "processed_total"
)


def normalize_metrics(metrics):
    now = time.time()

    stream_updated = float(
        metrics.pop("stream_updated_at", 0)
    )
    ai_updated = float(
        metrics.pop("ai_updated_at", 0)
    )

    if not stream_updated or now - stream_updated > 30:
        metrics["stream_eps"] = None
    if not ai_updated or now - ai_updated > 30:
        metrics["ai_scored_ps"] = None
        metrics["ai_p95_ms"] = None

    for name in REQUIRED_METRICS:
        if name not in metrics:
            metrics[name] = None

    metrics["beacon_timestamp"] = datetime.now(
        timezone.utc
    ).isoformat()
    return metrics


def main():
    kafka = KafkaMetrics()

    print("FraudShield Telemetry Started")
    print(f"Beacon interval: {INTERVAL} seconds")

    try:
        while True:
            started = time.monotonic()

            try:
                metrics = get_metrics()
                metrics.update(kafka.collect())
                metrics = normalize_metrics(metrics)

                response = send_beacon(metrics)

                print("METRICS:", json.dumps(metrics))
                print("BEACON RESPONSE:", response)

            except Exception as error:
                print("Telemetry error:", error)

            elapsed = time.monotonic() - started
            time.sleep(max(0, INTERVAL - elapsed))

    except KeyboardInterrupt:
        print("Telemetry stopped")

    finally:
        kafka.close()


if __name__ == "__main__":
    main()


