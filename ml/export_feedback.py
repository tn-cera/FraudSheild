import json
import sqlite3
import pandas as pd

db = sqlite3.connect(
    "data/feedback/analyst_labels.db"
)

records = db.execute(
    "SELECT payload FROM analyst_labels"
).fetchall()

rows = []

for (payload,) in records:
    data = json.loads(payload)

    rows.append({
        "txn_id": data["txn_id"],
        "amount": data["amount"],
        "txn_count_5m": data["txn_count_5m"],
        "new_payee": data["new_payee"],
        "risky_event": data["risky_event"],
        "distance_km": data["distance_km"],
        "channel": data["channel"],
        "is_fraud": data["analyst_label"],
        "feedback_at": data["feedback_at"]
    })

columns = [
    "txn_id", "amount", "txn_count_5m",
    "new_payee", "risky_event", "distance_km",
    "channel", "is_fraud", "feedback_at"
]

df = pd.DataFrame(rows, columns=columns)

df.to_csv(
    "data/feedback/retraining_labels.csv",
    index=False
)

print("Exported labelled transactions:", len(df))

db.close()
