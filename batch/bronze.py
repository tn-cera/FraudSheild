import json
import shutil
from pathlib import Path


def ingest_snapshot(source: Path, bronze: Path) -> dict:
    source = source.resolve()
    bronze = bronze.resolve()
    bronze.mkdir(parents=True, exist_ok=True)
    copied = {}

    for name in ("customers.csv", "merchants.csv", "transaction_history.csv"):
        source_file = source / name
        if not source_file.exists():
            continue
        destination = bronze / name
        shutil.copy2(source_file, destination)
        copied[name] = {
            "source": str(source_file),
            "destination": str(destination),
            "row_count": sum(1 for _ in destination.open("r", encoding="utf-8")) - 1
        }

    manifest = {
        "layer": "bronze",
        "source_dataset": "historical_snapshot",
        "files": copied
    }
    (bronze / "manifest.json").write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8"
    )
    return manifest