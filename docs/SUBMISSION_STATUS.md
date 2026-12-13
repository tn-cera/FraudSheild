# FraudShield Submission Status

Portal acceptance is not claimed unless explicitly confirmed by the user.

| Step | Requirement | Weight | Implementation status | Verification | Portal |
|---|---|---:|---|---|---|
| 4 | Batch ETL | 10% | Implemented locally; Databricks notebooks preserved | 50,000 Bronze/Silver; 123 Gold; 18/18 DQ | Not accepted |
| 6 | Real-time and batch AI | 14% | Real-time vectorized scoring implemented; batch graph implemented | AI smoke test passed; 9 graph candidates | Not accepted |
| 7 | Two live frontend views | 10% | Customer and analyst views implemented; mule candidates added | Source/test verification pending browser run | Not accepted |
| 10 | 1,000 EPS checkpoint | 8% | Script prepared; runtime benchmark pending | No sustained evidence yet | Not accepted |
| Final | 5,000 EPS benchmark | 10% | Script prepared; runtime benchmark pending | No 600-second evidence yet | Pending |
| Recovery | Worker/interruption recovery | part of final | Not executed | Existing checkpoints preserved | Pending |

## Remaining external blockers

- Docker infrastructure must remain healthy for Spark and load tests.
- 5,000 EPS throughput and browser latency require an executed runtime test.
- Databricks credentials/workspace access are required for remote job execution.
- Saarthi360 credentials are required for live beacon verification.

## Measured blockers

- 1,000 EPS: producer delivery succeeded, but lag grew and browser e2e p95 was not measured, so this step is not passed.
- 5,000 EPS: not launched because current lag was already growing after the 1,000 EPS run.
- Beacon: endpoint is reachable, but the supplied key currently returns `403 Wrong beacon key`; regenerate/recopy the team beacon key from Saarthi360 before re-testing.
