# FraudShield recovery delivery

The local demo runs in D:\FraudShield-recovery on fix/end-to-end-recovery, based on 482bc66. The original main checkout and its four backups remain untouched. The latest local acceptance tests cover Kafka, Redis, FastAPI, Spark, React and the simulator. Model training and batch ETL are finite jobs. The delivery is partial. Sustained capacity and official acceptance remain open.

## Changes and verification

- f564015 adds scripts/start_all.ps1, fixes batch/export.py permissions for the shared Spark group and corrects tests that assumed immediate Spark readiness or an unchanged Redis payer.
- c091ddc adds infra/laptop.env, scripts/load_stages.py, buffered finite-run delivery logging and pipelined timestamp-guarded Redis projections. The three-core profile improved short low-load latency. Redis pipelining did not reduce the final high-load p95. The driver still collects each microbatch and sends one HTTP request to a single SQLite writer. Acknowledgements buffered in a finite load test can be lost from its audit file on abrupt process termination.
- 672800b adds CI, a permissions regression test, browser network and console checks and one-interval beacon operation. Nine local pytest cases passed. Hosted CI was not verified.
- Edge verified payment approval, analyst search, false alarm, 15 mule transfers, graph highlighting and mobile width. The API accepted Confirm Fraud. Edge reconnected after API restart. See reports/proof/dashboard and reports/proof/recovery/reconnect.txt.
- The repaired batch matched 57,088 Bronze offsets, processed 44,237 transactions with no missing scores and identified 50 amounts above 100,000. This snapshot predates subsequent tests. Live quality and held-out model metrics measure different populations.
- Held-out synthetic v1 precision 0.750, recall 0.857, F1 0.800, ROC-AUC 0.9958, PR-AUC 0.8153, FPR 0.00451. Feedback candidate review1 had F1 0.755 on its own split and was left inactive.
- Broker 3 outage deliveries increased from 58 to 119. All 400 acknowledgements reconciled. Redis retained the restart marker. A 1,200-event run reconciled around Spark stop/start, with concurrent simulator lag of 16. Exact failure inside a specific microbatch and every possible outbox crash window remain unproven. Edge tests observed two accepted, two duplicate, two invalid and one late record.
- Official Saarthi checkpoints and prior grades are unknown. The login page was inaccessible to the research tool and no beacon key was available. No submission was sent. Only the authenticated team can verify the portal contract and supply the official key through the secure prompt. Run python ops/beacon.py --once for local telemetry.

## Short load diagnostics

Each pair shows original logging followed by buffered finite runs. The 10 EPS stage requested 150 events. Other stages requested three seconds of events. Stream and scoring rates include process startup and reconciliation. CPU and memory snapshots are in reports/proof/benchmark. The pass flag in these ungated files covers integrity only. No sustained maximum was established.

|Requested/s|Ack/s|Stream/s|Scored/s|AI p95 ms|E2E p95 ms|Lag|
|---:|---:|---:|---:|---:|---:|---:|
|10|10.06|5.80|4.95|6.49|2399.00|0.00|
|10|10.06|5.26|4.49|11.08|1867.00|0.00|
|100|99.94|21.97|17.50|5.46|2779.00|0.00|
|100|100.09|18.32|14.60|7.79|1958.00|0.00|
|500|489.22|101.37|79.14|5.29|3859.00|0.00|
|500|496.57|81.57|63.68|20.42|5409.00|0.00|
|1000|748.63|169.31|131.95|5.66|4752.00|0.00|
|1000|970.06|134.93|105.15|10.85|7639.00|0.00|
|2500|742.70|244.65|188.67|5.59|9330.00|0.00|
|2500|2429.88|210.25|162.14|10.65|19063.00|0.00|
|5000|964.59|295.66|228.72|7.94|24182.00|0.00|
|5000|4829.74|248.12|191.95|11.49|40555.00|0.00|

The final gated burst after Redis changes acknowledged 15,000 at 4,990.97/s. All 11,604 expected decisions reconciled without missing or duplicate IDs. Lag drained to zero. AI p95 was 12.77 ms and end-to-end p95 was 41,625 ms. This fails the 3,000 ms limit. The 600-second benchmark was not run. The full preset exceeds the available Docker memory budget and short stages already exceeded the latency budget. Sustained testing needs a separately sized host and further work on microbatch processing.

## Reproduce in PowerShell

~~~powershell
Set-Location D:\FraudShield-recovery
$env:COMPOSE_PROJECT_NAME='fsrecovery'
$env:COMPOSE_ENV_FILES='infra/laptop.env'
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/start_all.ps1
~~~

See README.md for individual commands. Evidence under reports/proof/recovery includes Kafka metadata, model evaluations, live telemetry, batch manifest, test and restart results. See EXECUTION_TRACKER.md for group definitions.

|Local recovery groups|Verified|Failed|Blocked|
|---|---:|---:|---:|
|14 at report preparation|11|1 performance|2 portal and PR creation|

These group counts do not represent official scoring or an exhaustive code audit.

## GitHub delivery

Evidence commit 802b69b reached origin/fix/end-to-end-recovery. GitHub rejected draft PR creation with HTTP 403 for the integration. Open https://github.com/tn-cera/FraudSheild/compare/main...fix/end-to-end-recovery and use PULL_REQUEST.md for the draft. No change to main was requested or made.
