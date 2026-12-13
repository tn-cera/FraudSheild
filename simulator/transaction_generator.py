import random
import uuid

from datetime import datetime, timezone
from config.settings import settings
from simulator.reference_generator import CITIES
from simulator.fraud_scenarios import inject_fraud


def generate_transaction():

    user_id = random.randint(1, 10000)

    city = list(CITIES)[user_id % len(CITIES)]
    lat, lon = CITIES[city]

    merchant_id = (
        10001 + user_id % 10000
        if random.random() < 0.8
        else random.randint(10001, 20000)
    )

    transaction = {
        "txn_id": str(uuid.uuid4()),
        "payer_vpa": f"user{user_id}@upi",
        "payee_vpa": f"merchant{merchant_id}@upi",
        "amount": round(
            min(100000, random.lognormvariate(6.8, 1.4)), 2
        ),
        "device_id": f"DEV{user_id}",
        "ip_city": city,
        "lat": lat,
        "lon": lon,
        "channel": random.choice(["app", "QR", "collect"]),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "is_fraud": 0,
        "fraud_scenario": "NORMAL"
    }

    if random.random() < settings.FRAUD_RATE:
        transaction = inject_fraud(transaction)

    return transaction
