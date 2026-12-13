import argparse
import json
from pathlib import Path

from batch.bronze import ingest_snapshot
from batch.silver import build_silver
from batch.gold import build_gold
from batch.mule_detection import main as build_mule
from batch.dq import run_data_quality


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--reference",
        default="data/reference"
    )
    parser.add_argument(
        "--bronze",
        default="data/bronze"
    )
    parser.add_argument(
        "--silver",
        default="data/silver"
    )
    parser.add_argument(
        "--gold",
        default="data/gold"
    )
    args = parser.parse_args()

    bronze = Path(args.bronze)
    silver = Path(args.silver)
    gold = Path(args.gold)

    bronze_report = ingest_snapshot(
        Path(args.reference), bronze
    )
    silver_report = build_silver(bronze, silver)
    gold_report = build_gold(silver, gold)
    build_mule()
    dq_report = run_data_quality(
        Path(args.reference),
        bronze,
        silver,
        gold
    )

    try:
        import redis
        client = redis.Redis(
            host="localhost",
            port=6379,
            decode_responses=True
        )
        client.hset("fraudshield:telemetry", mapping={
            "gold_rows": gold_report["gold_rows"],
            "dq_checks": dq_report["dq_passed"]
        })
    except Exception as error:
        print("Batch telemetry unavailable:", error)

    print(json.dumps({
        "bronze": bronze_report,
        "silver": silver_report,
        "gold": gold_report,
        "dq": dq_report
    }, indent=2))


if __name__ == "__main__":
    main()
