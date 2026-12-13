import json
import math
import redis
import os

from datetime import timezone

client = redis.Redis(
    host=os.getenv("REDIS_HOST", "localhost"),
    port=6379,
    decode_responses=True
)

RISKY_EVENTS = {
    "OTP_fail", "SIM_change",
    "new_device", "password_reset"
}


def distance_km(lat1, lon1, lat2, lon2):

    p1, p2 = math.radians(lat1), math.radians(lat2)

    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)

    a = (
        math.sin(dlat / 2) ** 2
        + math.cos(p1) * math.cos(p2)
        * math.sin(dlon / 2) ** 2
    )

    return 6371 * 2 * math.asin(
        math.sqrt(min(1, max(0, a)))
    )


def process_event(row):

    user = row["user_id"]
    event_id = row["record_id"]

    ts = row["event_time"].replace(
        tzinfo=timezone.utc
    ).timestamp()

    prefix = f"fraudshield:user:{user}"

    txn_key = f"{prefix}:transactions"
    risk_key = f"{prefix}:risk_events"
    payee_key = f"{prefix}:payees"
    feature_key = f"{prefix}:features"

    if row["topic"] == "app_event":

        if row["event"] in RISKY_EVENTS:

            member = json.dumps({
                "id": event_id,
                "event": row["event"]
            })

            client.zadd(risk_key, {member: ts})
            client.expire(risk_key, 172800)

        return None

    history = client.zrangebyscore(
        txn_key, ts - 3600, ts
    )

    history = [
        json.loads(item) for item in history
    ]

    history = [
        item for item in history
        if item["id"] != event_id
    ]

    recent_5m = [
        item for item in history
        if item["ts"] >= ts - 300
    ]

    first_seen = client.zscore(
        payee_key, row["payee_vpa"]
    )

    new_payee = int(
        first_seen is None or first_seen >= ts
    )

    distance = 0.0

    if history:

        previous = max(
            history, key=lambda item: item["ts"]
        )

        distance = distance_km(
            previous["lat"],
            previous["lon"],
            row["lat"],
            row["lon"]
        )

    risky_events = client.zrangebyscore(
        risk_key, ts - 86400, ts
    )

    risky_events = [
        json.loads(item)["event"]
        for item in risky_events
    ]

    features = {
        "txn_id": row["txn_id"],
        "user_id": user,
        "amount": float(row["amount"]),
        "channel": row["channel"],
        "txn_count_5m": len(recent_5m) + 1,
        "txn_count_1h": len(history) + 1,
        "amount_sum_5m": round(
            sum(item["amount"] for item in recent_5m)
            + row["amount"], 2
        ),
        "amount_sum_1h": round(
            sum(item["amount"] for item in history)
            + row["amount"], 2
        ),
        "new_payee": new_payee,
        "distance_km": round(distance, 2),
        "risky_event": int(bool(risky_events)),
        "sim_change_24h": int(
            "SIM_change" in risky_events
        ),
        "city_mismatch": int(row["city_mismatch"]),
        "event_timestamp": ts
    }

    member = json.dumps({
        "id": event_id,
        "ts": ts,
        "amount": float(row["amount"]),
        "lat": row["lat"],
        "lon": row["lon"]
    })

    latest = client.hget(
        feature_key, "event_timestamp"
    )

    pipe = client.pipeline()

    pipe.zadd(txn_key, {member: ts})

    pipe.zremrangebyscore(
        txn_key, "-inf", ts - 7200
    )

    pipe.expire(txn_key, 172800)

    pipe.zadd(
        payee_key,
        {row["payee_vpa"]: ts},
        lt=True
    )

    pipe.zremrangebyscore(
        risk_key, "-inf", ts - 172800
    )

    if latest is None or ts >= float(latest):

        pipe.hset(feature_key, mapping=features)
        pipe.expire(feature_key, 172800)

    pipe.execute()

    return features
