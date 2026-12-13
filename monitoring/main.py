import os
import time
import json

from dotenv import load_dotenv
from monitoring.metrics import get_metrics
from monitoring.kafka_metrics import KafkaMetrics
from monitoring.beacon import send_beacon

load_dotenv()

INTERVAL = int(os.getenv("SAARTHI_BEACON_INTERVAL", "10"))


def main():
    kafka = KafkaMetrics()

    print("FraudShield Telemetry Started")
    print(f"Beacon interval: {INTERVAL} seconds")

    try:
        while True:
            started = time.monotonic()

            try:
                metrics = get_metrics()
                updated = metrics.pop('stream_updated_at', 0)
                if time.time() - updated > 30:
                    metrics['stream_eps'] = 0
                ai_updated = metrics.pop('ai_updated_at', 0)
                if time.time() - ai_updated > 30:
                    metrics['ai_scored_ps'] = 0
                    metrics['ai_p95_ms'] = 0
                metrics.update(kafka.collect())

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


