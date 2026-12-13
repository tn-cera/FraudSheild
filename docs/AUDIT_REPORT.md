# FraudShield Audit Report

Audit date: 2026-12-13

## Confirmed baseline

| Area | Existing implementation | Confirmed or recent evidence | Missing or failed behavior | Root cause | Verification |
|---|---|---|---|---|---|
| Runtime | Docker Compose services exist | Kafka, Redis and Spark containers are present; Redis is healthy | Compose recreation previously failed Kafka startup | Existing broker volume cluster ID did not match the Compose-generated cluster ID | Docker logs and `docker ps` |
| Redis | Telemetry and hot features in Redis | `used_memory=127.04M`, `maxmemory=128M`, policy `noeviction` | Memory can stop writes at 128 MB | Redis limit too close to observed usage | `redis-cli INFO memory` |
| Kafka backlog | Existing topic data and checkpoints | Historical lag was 433,978; processed 161,788 of 668,898 produced | End-to-end backlog and 67-minute stale result risk | Historical backlog and no evidence of sustained drain | Kafka/Redis snapshots |
| Streaming | Spark read/validation/dedup/enrichment/foreachBatch | Landing Parquet and 33 batches exist | Decision delivery is missing from `fraud_decisions` and `fraud_alerts` Kafka topics | `process_batch` publishes only Redis and cold Parquet | Source and topic inspection |
| Real-time AI | Vectorized XGBoost batch scoring exists | Model metadata is available; existing model metrics JSON is genuine held-out synthetic model evidence | Batch modules and per-batch duplicate identity need hardening | Streaming counters do not reconcile rejected/duplicate/app events explicitly | Source and model metadata |
| Frontends | Customer and analyst HTML exist | Both routes and WebSocket code exist | Mule candidates and robust pending recovery are incomplete | No dedicated API/UI sections | Source inspection |
| Batch | Databricks notebooks are populated | Historical Bronze/Silver/Gold and 18/18 DQ notebook evidence exists | Local batch Python modules are empty; live export integration and Gold model metrics are incomplete | Batch local modules were placeholders and notebook/remote pipeline was not integrated | File and notebook inspection |
| Telemetry | Redis/Kafka/stream beacon modules exist | Required fields are partly stored | Stale and conflicting timestamps/definitions remain | Independent components overwrite metric fields | Source and Redis snapshot |
| Benchmarks | 1,000 EPS script exists | No 1,000 or 5,000 sustained benchmark evidence is present | 5,000 script/watch script absent | Load testing not yet completed | Repository and evidence inspection |
| Recovery | Spark checkpoints exist | Existing checkpoints are present | No measured restart/recovery evidence | Recovery test not executed | Checkpoint and runtime inspection |

## Suspected issues requiring measurement

- Spark microbatches may be bottlenecked by repeated Redis round trips and collect/Parquet operations.
- The 128 MB Redis noeviction policy may reject feature/decision writes under load.
- Kafka lag is likely stale but must be reconciled against current offsets after a fresh run.
- The simulator pacing loop can be more efficient at 5,000 EPS.
- The current 1,000 EPS script runs for 60 seconds and does not capture all required evidence fields.
- Browser ack latency is only measured after a WebSocket ack; no baseline exists without live clients.

## Immediate implementation plan

1. Preserve existing checkpoints and data; fix broker cluster identity and Redis capacity.
2. Publish every scored transaction to `fraud_decisions` and non-approve decisions to `fraud_alerts`.
3. Complete local batch Bronze/Silver/Gold/DQ modules and mule output integration.
4. Add reliable backend candidate and feedback APIs and front-end candidate presentation.
5. Add 5,000 EPS and telemetry scripts with measured JSON evidence.
6. Run focused tests, progressive load checks, and one recovery test only after runtime dependencies are healthy.

## Repository state

- Uncommitted streaming edits existed before this audit and are preserved.
- No historical/remote portal acceptance is inferred from this audit.
