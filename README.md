# FraudShield

Real-time UPI Fraud Detection and Risk Analytics Platform.

## Implemented components

- Kafka ingestion for UPI and application events
- Spark Structured Streaming validation, deduplication, enrichment and AI scoring
- Vectorized XGBoost inference with explanations and business-rule decisions
- Redis hot storage and bounded frontend history
- FastAPI customer and analyst views with WebSocket delivery
- Local Bronze, Silver, Gold and data-quality execution
- Mule-account graph output and batch candidate API

## Start infrastructure

```powershell
docker compose -f docker-compose.yml -f docker-compose.spark.yml up -d
.\scripts\create_topics.ps1
```

## Run services

```powershell
.\.venv\Scripts\python.exe -m backend.main
.\.venv\Scripts\python.exe -m streaming.main
.\.venv\Scripts\python.exe -m simulator.main --rate 100 --duration 60
```

Frontend URLs:

- Customer: `http://localhost:8000/customer`
- Analyst: `http://localhost:8000/analyst`

## Run local batch ETL

```powershell
.\.venv\Scripts\python.exe -m batch
```

The local execution reads `data/reference`, writes Bronze/Silver/Gold CSV outputs, runs 18 DQ checks, refreshes Mule candidates and writes batch telemetry to Redis. The Databricks notebooks remain available for workspace execution.

## Verification

```powershell
.\.venv\Scripts\python.exe -m tests.test_foundation
.\.venv\Scripts\python.exe -m tests.test_ai_scoring
.\.venv\Scripts\python.exe -m compileall -q backend batch ml monitoring streaming simulator tests common config
```

## Current measured batch results

- Historical transactions: 50,000
- Silver transactions: 50,000
- Rejected transactions: 0
- Local Gold rows: 123
- Data-quality checks: 18/18 passed
- Mule candidates: 9
- Redis `gold_rows`: 123
- Redis `dq_checks`: 18

These synthetic batch counts are not real-world banking accuracy evidence.

## Project Overview

FraudShield is an end-to-end data engineering and machine
learning platform designed to detect suspicious UPI
transactions, analyze behavioral patterns, and identify
potential mule-account networks.

## Objectives

- Real-time transaction and application event ingestion.
- Synthetic historical and streaming data generation.
- Data validation, deduplication and transformation.
- Real-time fraud detection and risk scoring.
- Historical analytics using Medallion Architecture.
- Mule-account network detection.
- Customer and analyst dashboards.
- Performance and fault-recovery testing.

## Planned Technology Stack

| Component | Technology |
|---|---|
| Programming | Python 3.11 |
| Infrastructure | Docker Compose |
| Data Generation | Faker |
| Event Streaming | Apache Kafka |
| Kafka Monitoring | Kafka UI |
| Data Processing | Apache Spark |
| Lakehouse | Delta Lake |
| Hot Storage | Redis |
| Machine Learning | XGBoost |
| Graph Analytics | NetworkX |
| Experiment Tracking | MLflow |
| Backend | FastAPI |
| Frontend | React |
| Version Control | Git and GitHub |

## Project Structure

- infrastructure/ - Container configurations
- config/ - Centralized configuration
- common/ - Shared utilities and schemas
- simulator/ - Synthetic data generation
- streaming/ - Real-time processing
- batch/ - Historical data processing
- ml/ - Machine learning
- backend/ - API services
- frontend/ - User interfaces
- data/ - Datasets and lakehouse storage
- checkpoints/ - Streaming recovery state
- models/ - Model artifacts
- scripts/ - Utility scripts
- tests/ - Project testing
- docs/ - Project documentation

## Local Python Setup

    py -3.11 -m venv .venv
    .\.venv\Scripts\Activate.ps1
    python -m pip install -r requirements.txt

## Environment Configuration

Copy .env.example to .env and update the required values.

## Foundation Verification

    python -m tests.test_foundation

## Development Status

Project foundation initialized.
Infrastructure deployment and pipeline implementation pending.

