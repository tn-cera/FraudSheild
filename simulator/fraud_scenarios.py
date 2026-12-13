import random


def inject_fraud(transaction):

    scenario = random.choice([
        "HIGH_VALUE",
        "LOCATION_ANOMALY",
        "NEW_DEVICE",
        "MULE_TRANSFER"
    ])

    transaction["is_fraud"] = 1
    transaction["fraud_scenario"] = scenario

    if scenario == "HIGH_VALUE":
        transaction["amount"] = round(
            random.uniform(25000, 100000), 2
        )

    elif scenario == "LOCATION_ANOMALY":
        city, lat, lon = random.choice([
            ("Delhi", 28.6139, 77.2090),
            ("Mumbai", 19.0760, 72.8777),
            ("Bengaluru", 12.9716, 77.5946)
        ])

        transaction["ip_city"] = city
        transaction["lat"] = lat
        transaction["lon"] = lon

    elif scenario == "NEW_DEVICE":
        transaction["device_id"] = (
            f"UNKNOWN{random.randint(1, 9999)}"
        )

    elif scenario == "MULE_TRANSFER":
        transaction["payee_vpa"] = (
            f"mule{random.randint(1, 20)}@upi"
        )
        transaction["amount"] = round(
            random.uniform(5000, 40000), 2
        )

    return transaction
