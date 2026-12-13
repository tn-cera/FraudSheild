# FraudShield Performance Report

## Executed checks

| Check | Requested | Result | Status |
|---|---:|---|---|
| Foundation test | N/A | Passed | PASS |
| AI smoke test | Valid transaction | HOLD with model version `20261213_131316` | PASS |
| Local batch pipeline | 50,000 historical transactions | 50,000 Silver, 123 Gold rows | PASS |
| Local DQ suite | 18 checks | 18/18 passed | PASS |

## Historical runtime snapshot

The repository retained a prior Redis snapshot:

- Produced: 668,898
- Processed: 161,788
- Lag: 433,978
- Stream: 108.18 EPS
- AI: 86.85 EPS
- AI p95: 8.806 ms

This is historical evidence, not a sustained benchmark.

## Pending measured benchmarks

- 100/250/500/1,000/2,000 progressive load tests
- 1,000 EPS sustained benchmark
- 5,000 EPS for 600 seconds
- End-to-end browser p95
- Kafka worker/Spark recovery test

## 1,000 EPS checkpoint result

A 60-second 1,000 EPS run was executed. The producer acknowledged 59,987 of 59,989 deliveries (999.78 EPS), with zero delivery failures. Spark measured 289.63 EPS and AI measured 233.19 EPS at that capture. AI p95 was 17.882 ms.

The run **did not pass**: Kafka lag grew from 739,398 to 759,690 and no browser acknowledgement samples produced an end-to-end p95 value. The 5,000 EPS 600-second run was not launched while lag was growing, per the benchmark safety rule.

Genuine evidence: [benchmark_1000.json](/D:/FraudShield/docs/evidence/benchmark_1000.json)

The scripts [load_test_1000.ps1](/D:/FraudShield/scripts/load_test_1000.ps1) and [load_test_5000.ps1](/D:/FraudShield/scripts/load_test_5000.ps1) are prepared. Final JSON evidence must be generated only by execution.
