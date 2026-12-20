# FraudShield

Synthetic UPI payment monitoring with customer decisions and analyst review. No real funds move. The simulator and FastAPI publish to three KRaft brokers. Spark validates both topics and submits bounded microbatches to FastAPI. SQLite stores deduplication state, decisions and the delivery outbox. Redis holds live projections. XGBoost supplies probabilities and tree contributions. React receives WebSocket snapshots. PySpark derives Silver and Gold from Bronze Parquet and an immutable ledger snapshot.

## Windows quick start

Use Docker Desktop with Linux containers, Compose v2 or newer, PowerShell, and free ports 8000 and 5173. Run from the checkout root. The recovery machine used the linked Git worktree D:\FraudShield-recovery and an 8 GB Docker engine. Keep one Compose project name per checkout so the bind-mounted data and named checkpoints stay together.

~~~powershell
$env:COMPOSE_PROJECT_NAME='fsrecovery'
$env:COMPOSE_ENV_FILES='infra/laptop.env'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/start_all.ps1
~~~

The script builds images, checks topics and Redis, creates missing reference files, trains v1 if absent and waits for fresh decisions. Use -SkipBuild for unchanged images. Run docker compose stop simulator spark-streaming before docker compose stop to include profile services. Keep volumes intact.

Open [Customer payment](http://127.0.0.1:5173/payment), select a synthetic payer and payee, enter an amount and submit. In the [analyst console](http://127.0.0.1:5173/analyst) search by transaction ID, inspect three reasons, record feedback or run the mule-ring demo and select a graph node. [OpenAPI](http://127.0.0.1:8000/docs) documents HTTP operations. Live snapshots use /ws/live. GET /health checks dependencies and /metrics reports observed counters. The ledger and hot features must agree for a decision.

## Verification

Use the same PowerShell session. Host tests require Python 3.11+, Playwright and Edge. The application dependencies are inside Docker. Run the browser smoke test with simulator traffic. Stop the continuous producer for isolated benchmarks. The stages command uses local port 8000 and records elapsed rates including container launch and reconciliation. Each stats sample is a snapshot.

~~~powershell
docker compose run --rm --no-deps -T api sh -ec 'pip install --target /tmp/check pytest==8.4.2 && PYTHONPATH=/tmp/check:/code:/app python -m pytest -p no:cacheprovider -q /code/tests'
docker compose exec -T api python -m tests.stream_edges
python -m pip install playwright
python tests/browser_e2e.py --output reports/proof/dashboard
docker compose exec -T api python -m tests.inspect_storage
docker compose run --rm --no-deps -T spark-batch
python ops/beacon.py --once
docker compose stop simulator
python scripts/load_stages.py
& "$env:ProgramFiles\Git\bin\bash.exe" scripts/chaos_test.sh
docker compose start simulator
~~~

Use python ops/beacon.py --send only for authorized submission with the official beacon key. Local dry runs do not submit. On a benchmark host with enough RAM for infra/benchmark.env and a separate dataset, run bash scripts/benchmark_5k.sh after startup with the simulator stopped. Check all three gates in reconciliation.json. Short diagnostic integrity passes alone do not establish throughput or latency.

## Model and storage

simulator generates synthetic history. ml/train.py uses chronological splits, validation threshold selection and held-out testing. To evaluate feedback after collecting later labeled samples, run docker compose run --rm --no-deps ml-training python -m ml.train --feedback --version review2 with a new version each time. Keep v1 active until a candidate is reviewed. data/batch/LATEST.json identifies the published snapshot. reports/proof/recovery holds measurements. See FINAL_DELIVERY_REPORT.md for measured performance, recovery and limitations. The single Spark driver, HTTP microbatch handoff and serialized SQLite writes limit throughput. Kafka delivery and SQLite acknowledgement are separate operations, so a crash between them can replay an output.
