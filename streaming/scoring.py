import json
import time
import os
from pathlib import Path
import numpy as np
import xgboost as xgb

from streaming.feature_engineering import client

FEATURES = [
    "amount",
    "txn_count_5m",
    "new_payee",
    "risky_event",
    "distance_km",
    "channel_code"
]

CHANNELS = {"app": 0, "QR": 1, "collect": 2}

REASONS = {
    "amount": "Transaction amount",
    "txn_count_5m": "Transaction frequency",
    "new_payee": "Payee history",
    "risky_event": "Risky account activity",
    "distance_km": "Geographic movement",
    "channel_code": "Payment channel"
}

model = xgb.Booster(params={"nthread": 2})
BASE_DIR = Path(__file__).resolve().parent.parent
MODEL_DIR = Path(os.getenv("MODEL_PATH", str(BASE_DIR / "models")))
MODEL_FILE = MODEL_DIR / "fraud_xgb.json"
if not MODEL_FILE.exists():
    MODEL_FILE = Path("/app/models/fraud_xgb.json")
model.load_model(str(MODEL_FILE))
model.set_param({"nthread": 2})

METADATA_FILE = MODEL_DIR / "model_metadata.json"
if not METADATA_FILE.exists():
    METADATA_FILE = Path("/app/models/model_metadata.json")
with METADATA_FILE.open("r", encoding="utf-8") as file:
    metadata = json.load(file)


def score_batch(records):

    if not records:
        return []

    started = time.perf_counter()

    values = np.asarray([
        [
            f["amount"],
            f["txn_count_5m"],
            f["new_payee"],
            f["risky_event"],
            f["distance_km"],
            CHANNELS.get(f["channel"], -1)
        ]
        for f, row in records
    ], dtype=np.float32)

    matrix = xgb.DMatrix(
        values,
        feature_names=FEATURES,
        nthread=2
    )

    probabilities = model.predict(matrix)
    contributions = model.predict(
        matrix, pred_contribs=True
    )[:, :-1]

    pipe = client.pipeline(transaction=False)

    for features, row in records:
        pipe.sismember(
            "fraudshield:blocked_devices",
            row["device_id"]
        )

    blocked_devices = pipe.execute()

    results = []

    for i, (features, row) in enumerate(records):

        probability = float(probabilities[i])

        ranked = sorted(
            zip(FEATURES, contributions[i]),
            key=lambda item: abs(item[1]),
            reverse=True
        )

        reasons = [
            {
                "reason": REASONS[name],
                "contribution": round(float(value), 4)
            }
            for name, value in ranked[:3]
        ]

        if blocked_devices[i]:
            decision, rule = "BLOCK", "BLOCKED_DEVICE"

        elif (
            features["sim_change_24h"]
            and features["amount"] > 25000
        ):
            decision = "HOLD"
            rule = "RECENT_SIM_CHANGE_HIGH_VALUE"

        elif probability >= 0.85:
            decision, rule = "BLOCK", "HIGH_MODEL_RISK"

        elif probability >= 0.50:
            decision, rule = "HOLD", "MEDIUM_MODEL_RISK"

        else:
            decision, rule = "APPROVE", "LOW_MODEL_RISK"

        results.append({
            **features,
            "payer_vpa": row["payer_vpa"],
            "payee_vpa": row["payee_vpa"],
            "device_id": row["device_id"],
            "ip_city": row["ip_city"],
            "fraud_probability": round(probability, 4),
            "decision": decision,
            "rule": rule,
            "reasons": reasons,
            "model_version": metadata["model_version"],
            "ai_latency_ms": round(
                (time.perf_counter() - started) * 1000, 3
            ),
            "scored_at": time.time()
        })

    return results


def score_transaction(features, row):
    return score_batch([(features, row)])[0]
