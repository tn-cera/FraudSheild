"""Compare raw PaySim labels with the rows selected by FraudShield's optional import."""

import argparse
import csv
import json
import math
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class Counts:
    rows: int = 0
    fraud: int = 0

    def add(self, label):
        self.rows += 1
        self.fraud += label

    def summary(self):
        rate = round(100 * self.fraud / self.rows, 6) if self.rows else None
        return {"rows": self.rows, "fraud": self.fraud, "fraud_pct": rate}


@dataclass
class Population(Counts):
    steps: set[int] = field(default_factory=set)

    def observe(self, step, label):
        self.add(label)
        self.steps.add(step)

    def summary(self):
        return {
            **super().summary(),
            "distinct_steps": len(self.steps),
            "min_step": min(self.steps, default=None),
            "max_step": max(self.steps, default=None),
        }


def audit(path, limit=10_000):
    """Scan in file order. Keep aggregates only, even for the uncapped population."""
    if limit < 1:
        raise ValueError("PaySim row limit must be positive")
    raw, eligible, prefix = Population(), Population(), Population()
    by_type = defaultdict(Counts)
    excluded_amount = Counts()
    required = {"step", "type", "amount", "nameOrig", "nameDest", "isFraud"}

    with Path(path).open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, strict=True)
        header = next(reader, [])
        missing = required.difference(header)
        if missing:
            raise ValueError(f"Missing PaySim columns: {', '.join(sorted(missing))}")
        if len(header) != len(set(header)):
            raise ValueError("Duplicate PaySim column names")
        step_i, type_i, amount_i, label_i = map(header.index, ("step", "type", "amount", "isFraud"))
        for row in reader:
            if not row:
                continue
            if len(row) != len(header):
                raise ValueError(f"Unexpected column count on line {reader.line_num}")
            kind = row[type_i]
            try:
                step, label = int(row[step_i]), int(row[label_i])
                amount = float(row[amount_i])
            except ValueError as exc:
                raise ValueError(f"Invalid numeric value on line {reader.line_num}") from exc
            if not kind or step < 1 or label not in (0, 1):
                raise ValueError(f"Invalid type, step or label on line {reader.line_num}")
            raw.observe(step, label)
            by_type[kind].add(label)

            # Mirror ml.paysim.transform, then the islice in ml.train.examples.
            if kind not in {"TRANSFER", "CASH_OUT"}:
                continue
            if not math.isfinite(amount) or amount <= 0:
                excluded_amount.add(label)
                continue
            eligible.observe(step, label)
            if prefix.rows < limit:
                prefix.observe(step, label)

    if not raw.rows:
        raise ValueError("PaySim CSV has no data rows")
    return {
        "raw": raw.summary(),
        "by_type": {k: v.summary() for k, v in sorted(by_type.items())},
        "excluded_amount_after_type_filter": excluded_amount.summary(),
        "eligible": eligible.summary(),
        "paysim_limit": limit,
        "first_eligible_rows": prefix.summary(),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--paysim-limit", type=int, default=10_000)
    args = parser.parse_args()
    try:
        result = audit(args.csv, args.paysim_limit)
    except (OSError, ValueError, csv.Error) as error:
        parser.error(str(error))
    print(json.dumps(result, indent=2))
