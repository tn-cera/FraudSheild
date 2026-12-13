import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd


def run_data_quality(
    reference: Path,
    bronze: Path,
    silver: Path,
    gold: Path
) -> dict:
    reference = reference.resolve()
    bronze = bronze.resolve()
    silver = silver.resolve()
    gold = gold.resolve()

    source = pd.read_csv(reference / "transaction_history.csv")
    bronze_history = pd.read_csv(bronze / "transaction_history.csv")
    silver_history = pd.read_csv(silver / "silver_history.csv")
    rejected = pd.read_csv(silver / "silver_rejected.csv")

    checks = [
        ("source_bronze_customer_count", len(source) == len(bronze_history)),
        ("bronze_history_present", len(bronze_history) > 0),
        ("bronze_silver_reconciliation", len(silver_history) + len(rejected) <= len(bronze_history)),
        ("transaction_uniqueness", silver_history["txn_id"].is_unique),
        ("valid_transaction_amount", bool((pd.to_numeric(silver_history["amount"], errors="coerce") > 0).all())),
        ("valid_timestamp", bool(pd.to_datetime(silver_history["txn_ts"], errors="coerce", utc=True).notna().all())),
        ("valid_payment_channel", bool(silver_history["channel"].isin(["app", "QR", "collect"]).all())),
        ("label_values_valid", bool(silver_history["is_fraud"].isin([0, 1, -1]).all())),
        ("duplicate_handling", len(silver_history) == silver_history["txn_id"].nunique()),
        ("rejected_disjoint", set(silver_history["txn_id"]).isdisjoint(set(rejected["txn_id"]))),
        ("daily_aggregation_present", (gold / "gold_daily_summary.csv").exists()),
        ("channel_aggregation_present", (gold / "gold_fraud_by_channel.csv").exists()),
        ("city_aggregation_present", (gold / "gold_fraud_by_city.csv").exists()),
        ("hour_aggregation_present", (gold / "gold_fraud_by_hour.csv").exists()),
        ("daily_total_reconciles", len(silver_history) == int(pd.read_csv(gold / "gold_daily_summary.csv")["total_txns"].sum())),
        ("channel_total_reconciles", len(silver_history) == int(pd.read_csv(gold / "gold_fraud_by_channel.csv")["total_txns"].sum())),
        ("city_total_reconciles", len(silver_history) == int(pd.read_csv(gold / "gold_fraud_by_city.csv")["total_txns"].sum())),
        ("hour_total_reconciles", len(silver_history) == int(pd.read_csv(gold / "gold_fraud_by_hour.csv")["total_txns"].sum()))
    ]

    rows = []
    for name, passed in checks:
        rows.append({
            "check_name": name,
            "status": "PASS" if passed else "FAIL",
            "checked_at": datetime.now(timezone.utc).isoformat()
        })

    result = {
        "run_id": datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"),
        "dq_checks": len(rows),
        "dq_passed": sum(row["status"] == "PASS" for row in rows),
        "checks": rows
    }
    (gold / "dq_results.json").write_text(
        json.dumps(result, indent=2),
        encoding="utf-8"
    )
    pd.DataFrame(rows).to_csv(gold / "dq_results.csv", index=False)
    return result
