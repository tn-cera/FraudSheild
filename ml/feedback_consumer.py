import json
import sqlite3

from pathlib import Path
from confluent_kafka import Consumer

Path("data/feedback").mkdir(
    parents=True, exist_ok=True
)

db = sqlite3.connect(
    "data/feedback/analyst_labels.db"
)

db.execute("""
CREATE TABLE IF NOT EXISTS analyst_labels (
    txn_id TEXT PRIMARY KEY,
    analyst_label INTEGER NOT NULL,
    feedback_at TEXT NOT NULL,
    payload TEXT NOT NULL
)
""")

db.commit()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "fraudshield-feedback-v1",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["analyst_feedback"])

print("Analyst feedback consumer started")

try:
    while True:
        message = consumer.poll(1.0)

        if message is None:
            continue

        if message.error():
            print(message.error())
            continue

        record = json.loads(
            message.value().decode("utf-8")
        )

        db.execute("""
        INSERT INTO analyst_labels
        VALUES (?, ?, ?, ?)
        ON CONFLICT(txn_id) DO UPDATE SET
            analyst_label = excluded.analyst_label,
            feedback_at = excluded.feedback_at,
            payload = excluded.payload
        WHERE excluded.feedback_at >=
              analyst_labels.feedback_at
        """, (
            record["txn_id"],
            record["analyst_label"],
            record["feedback_at"],
            json.dumps(record)
        ))

        db.commit()

        consumer.commit(
            message=message,
            asynchronous=False
        )

        print(
            "LABEL SAVED:",
            record["txn_id"],
            record["analyst_label"],
            flush=True
        )

except KeyboardInterrupt:
    print("Feedback consumer stopped")

finally:
    consumer.close()
    db.close()
