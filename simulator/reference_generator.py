import csv
import random

from pathlib import Path
from datetime import datetime, timezone, timedelta
from faker import Faker


fake = Faker("en_IN")
random.seed(42)
Faker.seed(42)

CITIES = {
    "Pune": (18.5204, 73.8567),
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.6139, 77.2090),
    "Bengaluru": (12.9716, 77.5946),
    "Hyderabad": (17.3850, 78.4867)
}

CATEGORIES = [
    "Grocery", "Retail", "Food",
    "Travel", "Electronics", "Healthcare"
]

BASE = Path("data/reference")


def write_csv(filename, rows):
    with open(BASE / filename, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def generate():

    BASE.mkdir(parents=True, exist_ok=True)

    customers = []

    for i in range(1, 10001):
        customers.append({
            "user_id": f"user{i}",
            "payer_vpa": f"user{i}@upi",
            "name": fake.name(),
            "age_band": random.choice([
                "18-25", "26-35", "36-50", "51+"
            ]),
            "city": list(CITIES)[i % len(CITIES)],
            "account_age_days": random.randint(30, 3650)
        })

    write_csv("customers.csv", customers)

    merchants = []

    for i in range(10001, 20001):
        merchants.append({
            "merchant_id": f"merchant{i}",
            "payee_vpa": f"merchant{i}@upi",
            "category": random.choice(CATEGORIES)
        })

    write_csv("merchants.csv", merchants)

    history = []
    now = datetime.now(timezone.utc)

    for i in range(50000):

        fraud = int(random.random() < 0.02)

        amount = round(
            random.lognormvariate(
                9.5 if fraud else 6.8,
                1.4
            ), 2
        )

        history.append({
            "txn_id": f"HIST{i}",
            "payer_vpa": f"user{random.randint(1, 10000)}@upi",
            "payee_vpa": f"merchant{random.randint(10001, 20000)}@upi",
            "amount": amount,
            "channel": random.choice(["app", "QR", "collect"]),
            "txn_count_5m": random.randint(3, 20) if fraud else random.randint(1, 6),
            "new_payee": int(random.random() < (0.8 if fraud else 0.2)),
            "risky_event": int(random.random() < (0.6 if fraud else 0.05)),
            "distance_km": round(random.uniform(0, 1500) if fraud else random.uniform(0, 50), 2),
            "is_fraud": fraud,
            "timestamp": (
                now - timedelta(
                    seconds=random.randint(0, 90 * 86400)
                )
            ).isoformat()
        })

    write_csv("transaction_history.csv", history)

    print("Customers generated:", len(customers))
    print("Merchants generated:", len(merchants))
    print("Historical transactions generated:", len(history))


if __name__ == "__main__":
    generate()
