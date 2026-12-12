# FraudShield — Batch Medallion Pipeline (Databricks)

Reproducible Bronze → Silver → Gold Delta Lake pipeline for UPI fraud analytics on synthetic **historical** data, plus a data-quality suite and a sequential Lakeflow job. Live Kafka/Parquet ingestion is intentionally **not** enabled yet — see [Live data (future)](#live-data-future).

## Layout

```text
batch/
  00_generate_data.ipynb        # one-time Faker bootstrap → frozen CSV snapshot in the volume
  01_bronze.ipynb               # all-string raw Delta + provenance (deterministic overwrite)
  02_silver.ipynb               # typed, validated, deduplicated, enriched
  03_gold.ipynb                 # daily fraud KPIs (UTC event date)
  04_data_quality.ipynb         # 18-check suite → dq_results; fails job on critical errors
  job_config.json               # documented job configuration
  tests/
    test_validation_fixtures.ipynb  # isolated fixture tests (dup/conflict/reject/null-label/zero-denominator)
```

## Configuration

All notebooks take the same three widget parameters, so a job passes them consistently to every task:

| Widget | Value | Meaning |
|---|---|---|
| `catalog` | `fraudshield` | Unity Catalog |
| `schema` | `raw` | Schema (the managed volume `datasets` lives here) |
| `root` | `/Volumes/fraudshield/raw/datasets` | Managed volume root; CSV snapshot under `reference/` |

The spec's example (`workspace.fraudshield`) maps onto this workspace as catalog `fraudshield`, schema `raw`. The pre-existing `PS_2017…log.csv` in the volume is **unrelated** to this pipeline and was left untouched. All event dates/hours are UTC.

## Run order

1. `00_generate_data` — **manual, once**. Reruns are forbidden: the snapshot is frozen (see `reference/_generation_metadata.json`: seed 42, Faker 36.1.1, generated 2026-12-12T22:11:53Z).
2. `01_bronze` → `02_silver` → `03_gold` → `04_data_quality` — scheduled by the Lakeflow job `fraudshield_batch_medallion` (max concurrent runs = 1, serverless).

## Verified run results (2026-12-12)

All numbers below are **measured**, not assumed:

| Stage | Table | Rows |
|---|---|---:|
| source | customers.csv / merchants.csv / transaction_history.csv | 10,000 / 10,000 / 50,000 |
| Bronze | `bronze_customers` / `bronze_merchants` / `bronze_history` | 10,000 / 10,000 / 50,000 |
| Silver | `silver_history` | 50,000 (100% label coverage; 0 rejected; 0 duplicates) |
| Silver | `silver_customers` / `silver_merchants` | 10,000 / 10,000 |
| Silver | `silver_rejected` | 0 (empty, typed schema present) |
| Gold | `gold_fraud_by_channel` | 273 |
| Gold | `gold_fraud_by_city` | 455 (KYC cities + `unknown` bucket via `city_type`) |
| Gold | `gold_fraud_by_hour` | 2,161 |
| Gold | `gold_daily_summary` | 91 (2026-09-13 → 2026-12-12) |
| Gold | `gold_model_metrics` | 0 — **PENDING**, never fabricated |

Overall historical fraud rate: **957 / 50,000 = 1.914%**. Labels are synthetic.

Data quality run `20261212T222208Z`: **18/18 checks PASS** (0 critical failures). Checks: Bronze counts = source counts; every Silver txn_id present in Bronze; history ∩ rejected = ∅; no duplicate `txn_id`; no invalid required fields (txn_id/amount/channel/timestamp/label); `fraud ≤ labelled ≤ total` and rates ∈ [0,1] in every Gold table; Gold totals reconcile to Silver by total, date and channel. A rerun on unchanged input reproduced identical business counts (idempotency verified — see `dq_results`, which keeps one row-set per `run_id`).

## Table schemas (backend handover)

* `silver_history` — `txn_id, payer_vpa, payee_vpa, amount decimal(18,2), channel, txn_count_5m int, new_payee int, risky_event int, distance_km double, is_fraud int, txn_ts timestamp, customer_user_id, age_band, kyc_city, account_age_days int, merchant_id, category, customer_matched bool, merchant_matched bool, _source_file, _run_id`. Customer city is `kyc_city` — never confused with a live `ip_city`.
* `gold_fraud_by_{channel,city,hour}` / `gold_daily_summary` — group cols (`date`, channel / (`city`,`city_type`) / `hour_utc`) + `source_dataset, total_txns, labelled_txns, fraud_txns, total_amount, fraud_rate` (null when `labelled_txns = 0`; unknown labels are never counted as non-fraud).
* `gold_model_metrics` — `date, model_version, tp, fp, tn, fn, precision, recall, evaluated_count, source_dataset, computed_at, note` (empty/PENDING until real predictions arrive, joined on `txn_id` with documented threshold/version).
* `dq_results` — `run_id, checked_at, check_name, observed_value, expected_value, critical, status` (append-only audit).

Example queries: overall fraud rate by day, top-risk cities, and channel comparison all run directly against `gold_daily_summary` / `gold_fraud_by_city` / `gold_fraud_by_channel`; sample outputs are persisted in the `03_gold` notebook.

## Design decisions

* **Bronze** is all-strings with provenance (`_source_file`, `_ingested_at`, `_source_dataset`, `_run_id`) and is deterministically **overwritten** — correct only for this frozen snapshot; never append the same snapshot twice.
* **Silver** rejects invalid records with explicit `reject_reason` + run ID; exact duplicates collapse, and a `txn_id` with *conflicting* payloads is quarantined **in full** (no arbitrary winner). Enrichment uses left joins on unique deduped keys, so rows never multiply; unmatched merchants (mule accounts) are retained and flagged.
* **`is_fraud` is the label, never a predictive feature** (nor `fraud_scenario`).
* **Gold** groups by UTC **event** date, and every grouping carries `source_dataset='historical'`.

## Live data (future)

When the streaming engineer delivers raw exports, they land in **separate** tables (`bronze_upi_events`, `bronze_app_events`, then `silver_upi_events`, `silver_app_events`), ingested incrementally with topic/partition/offset replay identity (manifest or Auto Loader). Live schemas (device/location/app-event fields, null labels, `ip_city`) are **never silently unioned** with historical tables; city metrics use `ip_city` separately from historical `kyc_city`. Enable only after inspecting a real sample.

## Known limitations

* Historical labels are synthetic (Faker, seed 42) — not real bank outcomes.
* `gold_model_metrics` is empty until the ML engineer supplies real predictions.
* The job has no schedule yet (run on demand; a paused daily 01:00 UTC cron is suggested in `job_config.json` and can be enabled after lead review).
* The unrelated `PS_2017…log.csv` PaySim file in the volume is not part of this pipeline.