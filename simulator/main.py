import argparse
import random
import time
import uuid

from datetime import datetime, timezone, timedelta

from config.settings import settings
from simulator.producer import KafkaProducer
from monitoring.simulator_metrics import SimulatorMetrics
from simulator.transaction_generator import generate_transaction
from simulator.app_event_generator import generate_app_event


def demo_attack(producer):

    user = "user101"

    event = generate_app_event()
    event.update({
        "user_id": user,
        "event": "SIM_change",
        "device_id": "UNKNOWN101"
    })

    producer.send(
        settings.KAFKA_TOPIC_APP_EVENTS,
        user,
        event
    )

    for i in range(15):

        txn = generate_transaction()

        txn.update({
            "txn_id": str(uuid.uuid4()),
            "payer_vpa": f"{user}@upi",
            "payee_vpa": f"mule{i + 1}@upi",
            "device_id": "UNKNOWN101",
            "amount": random.randint(26000, 45000),
            "is_fraud": 1,
            "fraud_scenario": "ACCOUNT_TAKEOVER"
        })

        producer.send(
            settings.KAFKA_TOPIC_TRANSACTIONS,
            user,
            txn
        )

        print(f"Attack transaction {i + 1}/15 published")
        time.sleep(1)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--rate", type=int, default=100)
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--demo-attack", action="store_true")

    args = parser.parse_args()

    if args.rate <= 0 or args.duration <= 0:
        parser.error("Rate and duration must be positive")

    producer = KafkaProducer()
    telemetry = SimulatorMetrics()

    if args.demo_attack:
        try:
            demo_attack(producer)
        finally:
            print("Pending:", producer.close())
            telemetry.report(producer.delivered, stopped=True)
            print("Delivered:", producer.delivered)
            print("Failed:", producer.failed)
        return

    stats = {
        "sent": 0,
        "transactions": 0,
        "app_events": 0,
        "fraud": 0,
        "duplicates": 0,
        "late": 0,
        "invalid": 0
    }

    start = time.monotonic()
    last_report = start

    print(f"Simulator started | Target: {args.rate} events/s")

    try:

        while time.monotonic() - start < args.duration:

            is_transaction = random.random() < 0.8

            if is_transaction:

                event = generate_transaction()
                topic = settings.KAFKA_TOPIC_TRANSACTIONS
                key = event["payer_vpa"].split("@")[0]

                stats["transactions"] += 1
                stats["fraud"] += event["is_fraud"]

            else:

                event = generate_app_event()
                topic = settings.KAFKA_TOPIC_APP_EVENTS
                key = event["user_id"]

                stats["app_events"] += 1

            if random.random() < 0.01:

                event["timestamp"] = (
                    datetime.now(timezone.utc)
                    - timedelta(minutes=random.randint(1, 15))
                ).isoformat()

                stats["late"] += 1

            if random.random() < 0.005:

                if is_transaction:
                    event["amount"] = -100
                else:
                    event["event"] = "INVALID_EVENT"

                stats["invalid"] += 1

            producer.send(topic, key, event)
            stats["sent"] += 1

            if random.random() < 0.01:

                producer.send(topic, key, event)
                stats["sent"] += 1
                stats["duplicates"] += 1

            now = time.monotonic()

            if now - last_report >= 5:

                print(
                    f"Sent: {stats['sent']} | "
                    f"Rate: {stats['sent'] / (now - start):.2f}/s | "
                    f"Delivered: {producer.delivered} | "
                    f"Failed: {producer.failed}",
                    flush=True
                )

                telemetry.report(producer.delivered)
                last_report = now

            remaining = (
                start + stats["sent"] / args.rate
                - time.monotonic()
            )

            if remaining > 0:
                time.sleep(remaining)

    except KeyboardInterrupt:
        print("Simulator stopped")

    finally:

        pending = producer.close()
        telemetry.report(producer.delivered, stopped=True)

        print("\n--- FINAL SIMULATOR REPORT ---")

        for key, value in stats.items():
            print(f"{key}: {value}")

        print("Delivered:", producer.delivered)
        print("Failed:", producer.failed)
        print("Pending:", pending)


if __name__ == "__main__":
    main()

