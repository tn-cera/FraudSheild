# FraudShield - System Architecture

## Architecture Diagram

```mermaid
flowchart TD
    A[Python and Faker Simulator]
    A --> B[UPI Transaction Topic]
    A --> C[Application Event Topic]

    subgraph Kafka
        B
        C
    end

    B --> D[Spark Structured Streaming]
    C --> D

    R[Customer KYC and Merchant Reference Data] --> D

    D --> E[Validation and Deduplication]
    E --> F[Rolling Feature Engineering]
    E --> DLQ[Dead Letter Topic]

    H[90 Day Labelled History] --> ML[XGBoost Training]
    ML --> M[Versioned Model]

    F --> S[Real Time Fraud Scoring]
    M --> S

    S --> J[Decision Rules]
    J --> K[Approve Hold Block]
    K --> L[Fraud Decisions Topic]
    K --> N[Fraud Alerts Topic]
    F --> REDIS[Redis Hot Store]

    D --> BR[Bronze Parquet]
    BR --> SI[Silver Parquet]
    SI --> GO[Gold Analytics]
    SI --> NX[NetworkX Mule Detection]

    L --> API[FastAPI and WebSocket]
    N --> API
    REDIS --> API
    NX --> API
    GO --> API

    API --> UI1[Customer Payment Screen]
    API --> UI2[Analyst Dashboard]
```

## Technology Decisions

| Technology | Responsibility |
|---|---|
| Python and Faker | Synthetic event simulation |
| Apache Kafka | Durable event ingestion |
| Spark Structured Streaming | Stream processing |
| Redis | Low latency feature storage |
| Parquet | Historical cold storage |
| XGBoost | Fraud probability prediction |
| NetworkX | Mule account graph analysis |
| FastAPI | Backend services |
| WebSocket | Live frontend updates |

## Kafka Configuration

- Single KRaft broker for resource-efficient local deployment.
- Six partitions for high-volume topics.
- At least three partitions per topic.
- Persistent Docker volume.
- Idempotent producer with acknowledgements enabled.
- Replication factor of one.

## Recovery Strategy

The planned resilience demonstration involves stopping and
recovering a Spark worker using persistent checkpoints.
Kafka retains incoming events during processing interruptions.

## Dataset Strategy

- 10000 synthetic customer profiles.
- 10000 synthetic merchant profiles.
- 50000 labelled historical transactions across a 90-day period.
- Live UPI transactions and application events generated independently.
- Synthetic fraud, duplicate, invalid and late events.

## Implementation Status

This document describes the target architecture.
Simulator and ingestion are the first implementation milestone.
Remaining components require implementation and verification.

## Limitations

The local deployment uses one Kafka broker and therefore
does not provide broker-level high availability.

Historical data is synthetic and model evaluation does not
establish real-world fraud detection performance.

Performance and recovery targets must be verified through testing.
