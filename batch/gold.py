import json
from pathlib import Path

import pandas as pd


def build_gold(silver: Path, gold: Path) -> dict:
    silver = silver.resolve()
    gold = gold.resolve()
    gold.mkdir(parents=True, exist_ok=True)

    df = pd.read_csv(silver / "silver_history.csv")
    df["txn_ts"] = pd.to_datetime(df["txn_ts"], errors="coerce", utc=True)
    df["labelled"] = df["is_fraud"].isin([0, 1])

    daily = df.assign(date=df["txn_ts"].dt.date).groupby(
        "date", dropna=False
    ).agg(
        total_txns=("txn_id", "count"),
        labelled_txns=("labelled", "sum"),
        fraud_txns=("is_fraud", lambda s: int(s.eq(1).sum()))
    ).reset_index()
    channel = df.groupby("channel", dropna=False).agg(
        total_txns=("txn_id", "count"),
        labelled_txns=("labelled", "sum"),
        fraud_txns=("is_fraud", lambda s: int(s.eq(1).sum()))
    ).reset_index()
    city = df.groupby("kyc_city", dropna=False).agg(
        total_txns=("txn_id", "count"),
        labelled_txns=("labelled", "sum"),
        fraud_txns=("is_fraud", lambda s: int(s.eq(1).sum()))
    ).reset_index()
    hourly = df.assign(hour_utc=df["txn_ts"].dt.hour).groupby(
        "hour_utc", dropna=False
    ).agg(
        total_txns=("txn_id", "count"),
        labelled_txns=("labelled", "sum"),
        fraud_txns=("is_fraud", lambda s: int(s.eq(1).sum()))
    ).reset_index()

    daily.to_csv(gold / "gold_daily_summary.csv", index=False)
    channel.to_csv(gold / "gold_fraud_by_channel.csv", index=False)
    city.to_csv(gold / "gold_fraud_by_city.csv", index=False)
    hourly.to_csv(gold / "gold_fraud_by_hour.csv", index=False)

    report = {
        "gold_rows": int(
            len(daily) + len(channel) + len(city) + len(hourly)
        ),
        "daily_rows": len(daily),
        "channel_rows": len(channel),
        "city_rows": len(city),
        "hour_rows": len(hourly)
    }
    (gold / "manifest.json").write_text(
        json.dumps(report, indent=2),
        encoding="utf-8"
    )
    pd.DataFrame(columns=[
        "date",
        "model_version",
        "tp",
        "fp",
        "tn",
        "fn",
        "precision",
        "recall",
        "evaluated_count",
        "source_dataset",
        "computed_at",
        "note"
    ]).to_csv(gold / "gold_model_metrics.csv", index=False)
    return report