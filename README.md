# FraudShield

Real-time UPI Fraud Detection and Risk Analytics Platform.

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

