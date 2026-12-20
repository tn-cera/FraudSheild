# FraudShield recovery execution tracker

Source of requirements is the supplied brief plus CODEX_MASTER_PROMPT.md. Official portal mapping remains unconfirmed. Evidence paths below are relative to reports/proof. Historical proof is excluded.

|ID and requirement|Existing behavior, issue and cause|Modification and files|Verification command|Result and evidence|Status|
|---|---|---|---|---|---|
|0 Official assessment|Login required, no beacon key|Keep ops/beacon.py local by default|python ops/beacon.py --once|Dry run only, recovery/telemetry.txt|BLOCKED|
|1 Three brokers and Redis|Engine offline, older checkout|Start Desktop, isolated Compose volumes|docker compose logs topic-init|Three brokers and 12 partition leaders observed, metadata in recovery/topics.txt|VERIFIED|
|2 References and synthetic events|Existing generator|Run simulator.reference and simulator.produce|docker compose run --rm reference|Both topics acknowledged, recovery/baseline.json|VERIFIED|
|3 Streaming and Redis|Simulator can supersede test payer|Check actual latest features in tests/stream_edges.py|docker compose exec -T api python -m tests.stream_edges|Concurrent pass, recovery/edge.json|VERIFIED|
|4 XGBoost|No local model|Run ml/train.py|docker compose run --rm ml-training|F1 0.8, recovery/v1.json|VERIFIED|
|5 Batch graph and Gold|Spark group lacked manifest writes|batch/export.py sets shared write bit|docker compose run --rm spark-batch|44,237 transactions, recovery/batch.json|VERIFIED|
|6 API and payments|Cold stream has no decisions|Check fresh totals in scripts/start_all.ps1|python tests/browser_e2e.py|Payment approved, dashboard/browser.json|VERIFIED|
|7 UI and graph|Default assertion expired on cold start|tests/browser_e2e.py waits for rows|python tests/browser_e2e.py|15 receipts and suspicious payer, dashboard/browser.json|VERIFIED|
|8 Analyst feedback|Existing frozen features|Train separate review1 using ml/train.py|docker compose run --rm ml-training python -m ml.train --feedback --version review1|False alarm persisted, recovery/review1.json|VERIFIED|
|9 Broker failover|Previously untested here|scripts/chaos_test.sh|bash scripts/chaos_test.sh|61 additional deliveries during outage, recovery/chaos.json|VERIFIED|
|10 Performance|Single CPU, synchronous receipt writes|scripts/load_stages.py and simulator/produce.py|python scripts/load_stages.py|High-rate latency exceeded, benchmark/stage-*.json|FAILED|
|11 Windows startup|README omitted streaming and model|scripts/start_all.ps1|powershell -File scripts/start_all.ps1|Fresh decisions, recovery/startup.txt|VERIFIED|
|12 Recovery and regression|Restart tests outstanding|tests and Compose|docker compose restart api redis|9 tests plus restart probes, recovery/replay.json, redis.txt and reconnect.txt|VERIFIED|
|13 Delivery|Legacy README|README and delivery report|git diff --check|Branch pushed, GitHub integration denied PR creation with HTTP 403|BLOCKED|
