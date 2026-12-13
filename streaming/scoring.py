import json
import time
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

CHANNELS = {
    "app": 0,
    "QR": 1,
    "collect": 2
}

REASONS = {
    "amount": "Transaction amount",
    "txn_count_5m": "Transaction frequency",
    "new_payee": "Payee history",
    "risky_event": "Risky account activity",
    "distance_km": "Geographic movement",
    "channel_code": "Payment channel"
}

model = xgb.Booster()
model.load_model("/app/models/fraud_xgb.json")

with open("/app/models/model_metadata.json") as file:
    metadata = json.load(file)


def score_transaction(features, row):

    started = time.perf_counter()

    values = [
        features["amount"],
        features["txn_count_5m"],
        features["new_payee"],
        features["risky_event"],
        features["distance_km"],
        CHANNELS.get(features["channel"], -1)
    ]

    matrix = xgb.DMatrix(
        np.array([values], dtype=np.float32),
        feature_names=FEATURES
    )

    probability = float(model.predict(matrix)[0])

    contributions = model.predict(
        matrix, pred_contribs=True
    )[0][:-1]

    ranked = sorted(
        zip(FEATURES, contributions),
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

    blocked_device = client.sismember(
        "fraudshield:blocked_devices",
        row["device_id"]
    )

    if blocked_device:

        decision = "BLOCK"
        rule = "BLOCKED_DEVICE"

    elif (
        features["sim_change_24h"]
        and features["amount"] > 25000
    ):

        decision = "HOLD"
        rule = "RECENT_SIM_CHANGE_HIGH_VALUE"

    elif probability >= 0.85:

        decision = "BLOCK"
        rule = "HIGH_MODEL_RISK"

    elif probability >= 0.50:

        decision = "HOLD"
        rule = "MEDIUM_MODEL_RISK"

    else:

        decision = "APPROVE"
        rule = "LOW_MODEL_RISK"

    latency = (
        time.perf_counter() - started
    ) * 1000

    return {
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
        "ai_latency_ms": round(latency, 3),
        "scored_at": time.time()
    }
