import json
from pathlib import Path

import pandas as pd


def build_silver(bronze: Path, silver: Path) -> dict:
    bronze = bronze.resolve()
    silver = silver.resolve()
    silver.mkdir(parents=True, exist_ok=True)

    txns = pd.read_csv(bronze / "transaction_history.csv")
    customers = pd.read_csv(bronze / "customers.csv")
    merchants = pd.read_csv(bronze / "merchants.csv")

    txns = txns.drop_duplicates(subset=["txn_id"], keep="first")
    txns["amount"] = pd.to_numeric(txns["amount"], errors="coerce")
    txns["txn_ts"] = pd.to_datetime(
        txns["timestamp"],
        errors="coerce",
        utc=True
    )

    valid = (
        txns["txn_id"].notna()
        & txns["payer_vpa"].notna()
        & txns["payee_vpa"].notna()
        & txns["amount"].gt(0)
        & txns["txn_ts"].notna()
    )
    rejected = txns.loc[~valid].copy()
    silver_history = txns.loc[valid].copy()

    silver_history = silver_history.merge(
        customers,
        on="payer_vpa",
        how="left"
    ).merge(
        merchants,
        on="payee_vpa",
        how="left"
    )
    if "city" in silver_history.columns:
        silver_history = silver_history.rename(
            columns={"city": "kyc_city"}
        )

    silver_history.to_csv(silver / "silver_history.csv", index=False)
    rejected.to_csv(silver / "silver_rejected.csv", index=False)
    customers.to_csv(silver / "silver_customers.csv", index=False)
    merchants.to_csv(silver / "silver_merchants.csv", index=False)

    report = {
        "silver_history_rows": len(silver_history),
        "silver_rejected_rows": len(rejected),
        "duplicate_txn_ids_removed": int(
            pd.read_csv(bronze / "transaction_history.csv")["txn_id"].duplicated().sum()
        )
    }
    (silver / "manifest.json").write_text(
        json.dumps(report, indent=2),
        encoding="utf-8"
    )
    return report