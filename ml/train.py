import json
import hashlib
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd

from xgboost import XGBClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import (
    precision_score,
    recall_score,
    f1_score,
    roc_auc_score,
    confusion_matrix,
    accuracy_score
)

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


def main():

    df = pd.read_csv(
        "data/reference/transaction_history.csv"
    )

    df["channel_code"] = df["channel"].map(CHANNELS)

    df = df.dropna(
        subset=FEATURES + ["is_fraud"]
    )

    X = df[FEATURES]
    y = df["is_fraud"]

    X_train, X_test, y_train, y_test = train_test_split(
        X,
        y,
        test_size=0.2,
        random_state=42,
        stratify=y
    )

    ratio = (
        (y_train == 0).sum()
        / (y_train == 1).sum()
    )

    model = XGBClassifier(
        n_estimators=100,
        max_depth=4,
        learning_rate=0.1,
        scale_pos_weight=ratio,
        eval_metric="logloss",
        random_state=42,
        n_jobs=2
    )

    model.fit(X_train, y_train)

    probabilities = model.predict_proba(X_test)[:, 1]
    predictions = (probabilities >= 0.5).astype(int)

    tn, fp, fn, tp = confusion_matrix(
        y_test, predictions, labels=[0, 1]
    ).ravel()

    version = datetime.now(timezone.utc).strftime(
        "%Y%m%d_%H%M%S"
    )

    metrics = {
        "model_version": version,
        "training_rows": len(X_train),
        "test_rows": len(X_test),
        "accuracy": float(
            accuracy_score(y_test, predictions)
        ),
        "precision": float(
            precision_score(y_test, predictions)
        ),
        "recall": float(
            recall_score(y_test, predictions)
        ),
        "f1": float(
            f1_score(y_test, predictions)
        ),
        "roc_auc": float(
            roc_auc_score(y_test, probabilities)
        ),
        "tp": int(tp),
        "tn": int(tn),
        "fp": int(fp),
        "fn": int(fn),
        "features": FEATURES
    }

    Path("models").mkdir(exist_ok=True)
    Path("docs/evidence").mkdir(
        parents=True, exist_ok=True
    )

    model_path = Path(
        f"models/fraud_xgb_{version}.json"
    )

    model.save_model(model_path)
    model.save_model("models/fraud_xgb.json")

    metrics["sha256"] = hashlib.sha256(
        model_path.read_bytes()
    ).hexdigest()

    Path("models/model_metadata.json").write_text(
        json.dumps(metrics, indent=4)
    )

    Path("docs/evidence/model_metrics.json").write_text(
        json.dumps(metrics, indent=4)
    )

    print(json.dumps(metrics, indent=4))
    print("MODEL TRAINING COMPLETED")


if __name__ == "__main__":
    main()
