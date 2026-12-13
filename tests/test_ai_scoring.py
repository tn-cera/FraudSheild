import json

from streaming.scoring import score_transaction

features = {
    "txn_id": "SMOKE_TEST",
    "user_id": "test_user",
    "amount": 35000.0,
    "channel": "app",
    "txn_count_5m": 12,
    "new_payee": 1,
    "risky_event": 1,
    "distance_km": 500.0,
    "sim_change_24h": 1
}

row = {
    "payer_vpa": "test_user@upi",
    "payee_vpa": "test_payee@upi",
    "device_id": "TEST_DEVICE",
    "ip_city": "Pune"
}

result = score_transaction(features, row)

assert 0 <= result["fraud_probability"] <= 1
assert len(result["reasons"]) == 3
assert result["decision"] == "HOLD"

print(json.dumps(result, indent=4))
print("AI SMOKE TEST PASSED")
