# Data dictionary and lineage

All customer, merchant, device and payment identities are synthetic. Amounts in the UPI simulator are INR. Event and scoring timestamps use UTC epoch milliseconds. The dashboard displays local time.

| Dataset | Key | Contents and lineage |
|---|---|---|
| `data/reference/customer_kyc.parquet` | `payer_vpa`, `user_id` | Seeded Indian Faker identities, age bands, home cities, KYC flags and account age at the reference date |
| `data/reference/merchants.parquet` | `payee_vpa` | Synthetic merchant names, categories and low/medium/high risk tiers |
| `data/reference/historical_txns_90d.parquet` | `txn_id` | Ninety days of generated transactions with amounts, devices, city coordinates, H3 cell, channel and simulation labels |
| `upi_txn` | Kafka key `payer_vpa` | Unique transaction ID, payer, payee, device, amount, channel, city, coordinates, timestamp and optional synthetic evaluation label |
| `app_event` | Kafka key `user_id` | Event ID, payer, user, device, timestamp and login, OTP failure, SIM change, new device or password reset |
| Bronze | topic, partition, offset | Raw JSON, string key, broker message timestamp and parsed event time. Includes malformed records and repeated logical IDs |
| Redis `fs:features:<payer>` | payer VPA | Latest event-time transaction feature vector, timestamp and transaction ID |
| `scored_txn` | Kafka key `txn_id` | Probability, decision, model version, scoring timestamp, latency, highest absolute tree contributions and payment context |
| `dead_letter` | topic/partition/offset | Original input and rejection reason |
| Silver | transaction or event ID | Deduplicated accepted inputs, cleaned payment records and model decisions |
| Gold | day, hour, city, channel or decision | Counts, amount, labeled fraud rate, quality metrics and account graph |
| `data/feedback/labels.parquet/` | feedback UUID | Analyst action, binary label, transaction ID, event time, review time and frozen feature JSON |

## Features

Training and serving call the same feature function. Transaction count and amount cover trailing five-minute and one-hour windows. Novel devices, new payees and average daily velocity look back 90 days. Geography uses the preceding known transaction, haversine distance, elapsed time, speed and H3 grid distance. A grid distance of -1 indicates unavailable traversal. App-event counts use 24 hours. Age, merchant tier, city mismatch and KYC come from reference data. Labels never enter the feature list.

## Optional PaySim input

Pass a locally supplied **synthetic PaySim** CSV to training with `--paysim /workspace/data/imports/paysim.csv`. The default cap is 10,000 retained rows. `--paysim-limit` controls that limit. TRANSFER and CASH_OUT rows retain their numeric amounts and original `isFraud` labels. Hourly `step` is anchored to the beginning of the synthetic history. Stable hashes map origin/destination identifiers into the synthetic catalog. Channel, city, device and H3 location are generated proxies. PaySim amounts have no asserted INR exchange rate. Balances and `isFlaggedFraud` are excluded. The baseline model uses only generated UPI history.

### How much of PaySim reaches training?

The optional import takes the first eligible rows in **CSV order**. In the file below, the default cap covers just eight of the 743 hourly steps. The fraud rate in that slice is **2.84 times** the rate among all eligible rows. Use the cap for a quick integration check. For an experiment intended to represent the full period, measure the time coverage and class balance of the selected rows first.

| PaySim population | Rows | Fraud labels | Fraud rate | Distinct hourly steps |
|---|---:|---:|---:|---:|
| All input rows | 6,362,620 | 8,213 | 0.1291% | 743 |
| Eligible for import | 2,770,393 | 8,197 | 0.2959% | 743 |
| First 10,000 eligible rows | 10,000 | 84 | 0.8400% | 8 (steps 1–8) |

These counts come from the [synthetic PaySim dataset](https://www.kaggle.com/datasets/ealaxi/paysim1), file `PS_20174392719_1491204439457_log.csv`. The denominator changes at each stage.

1. All 8,213 positive labels in this file occur in `TRANSFER` (4,097) or `CASH_OUT` (4,116). [The adapter](../ml/paysim.py) keeps those two types and requires a finite, positive amount. That amount check excludes 16 more rows, all labelled as fraud.
2. [Training](../ml/train.py) applies the limit **before** combining PaySim with generated history and sorting by timestamp. Sorting cannot restore hours omitted by the cap. A differently ordered CSV can produce a different sample.

The rates describe the PaySim portion alone. The [recorded baseline](../reports/proof/ai_model/evaluation.json) used generated UPI history only (`paysim_source` is null). This audit does not measure model performance or establish a fraud rate for real UPI payments.

#### Reproduce locally

Keep the CSV outside Git. From the repository root, run the following commands with Python 3.11 or newer. Replace the CSV path with your local path.

```sh
python scripts/audit_paysim.py data/imports/paysim.csv --paysim-limit 10000
python -m unittest discover -s tests -p test_paysim_audit.py -v
```

The [audit script](../scripts/audit_paysim.py) reads the whole CSV once and prints aggregate JSON. It uses only the Python standard library. It checks the structure, step, amount and label of each row, including rows beyond the cap. It counts fraud using `isFraud` and reports an undefined rate as `null` for an empty selection. It does not train a model or write to the pipeline.
