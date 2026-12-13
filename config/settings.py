import os
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env")


class Settings:

    # Application
    APP_NAME = os.getenv("APP_NAME", "FraudShield")
    APP_ENV = os.getenv("APP_ENV", "development")
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
    )
    KAFKA_INTERNAL_SERVERS = os.getenv(
        "KAFKA_INTERNAL_SERVERS", "kafka:29092"
    )
    KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "6"))
    KAFKA_REPLICATION_FACTOR = int(
        os.getenv("KAFKA_REPLICATION_FACTOR", "1")
    )

    # Kafka topics
    KAFKA_TOPIC_TRANSACTIONS = os.getenv(
        "KAFKA_TOPIC_TRANSACTIONS", "upi_txn"
    )
    KAFKA_TOPIC_APP_EVENTS = os.getenv(
        "KAFKA_TOPIC_APP_EVENTS", "app_event"
    )
    KAFKA_TOPIC_DECISIONS = os.getenv(
        "KAFKA_TOPIC_DECISIONS", "fraud_decisions"
    )
    KAFKA_TOPIC_ALERTS = os.getenv(
        "KAFKA_TOPIC_ALERTS", "fraud_alerts"
    )
    KAFKA_TOPIC_DLQ = os.getenv(
        "KAFKA_TOPIC_DLQ", "dead_letter"
    )
    KAFKA_TOPIC_FEEDBACK = os.getenv(
        "KAFKA_TOPIC_FEEDBACK", "analyst_feedback"
    )

    # Redis
    REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
    REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
    REDIS_DB = int(os.getenv("REDIS_DB", "0"))

    # Spark
    SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "FraudShield")
    SPARK_MASTER_URL = os.getenv(
        "SPARK_MASTER_URL", "spark://spark-master:7077"
    )
    SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "512m")
    SPARK_EXECUTOR_MEMORY = os.getenv("SPARK_EXECUTOR_MEMORY", "512m")
    SPARK_EXECUTOR_CORES = int(os.getenv("SPARK_EXECUTOR_CORES", "2"))
    SPARK_SHUFFLE_PARTITIONS = int(
        os.getenv("SPARK_SHUFFLE_PARTITIONS", "6")
    )

    # Data paths
    RAW_DATA_PATH = BASE_DIR / os.getenv("RAW_DATA_PATH", "data/raw")
    REFERENCE_DATA_PATH = BASE_DIR / os.getenv(
        "REFERENCE_DATA_PATH", "data/reference"
    )
    BRONZE_DATA_PATH = BASE_DIR / os.getenv(
        "BRONZE_DATA_PATH", "data/bronze"
    )
    SILVER_DATA_PATH = BASE_DIR / os.getenv(
        "SILVER_DATA_PATH", "data/silver"
    )
    GOLD_DATA_PATH = BASE_DIR / os.getenv(
        "GOLD_DATA_PATH", "data/gold"
    )
    QUARANTINE_DATA_PATH = BASE_DIR / os.getenv(
        "QUARANTINE_DATA_PATH", "data/quarantine"
    )
    CHECKPOINT_PATH = BASE_DIR / os.getenv(
        "CHECKPOINT_PATH", "checkpoints"
    )
    MODEL_PATH = BASE_DIR / os.getenv("MODEL_PATH", "models")

    # Simulator
    EVENTS_PER_SECOND = int(os.getenv("EVENTS_PER_SECOND", "100"))
    FRAUD_RATE = float(os.getenv("FRAUD_RATE", "0.02"))
    RANDOM_SEED = int(os.getenv("RANDOM_SEED", "42"))

    # Backend
    API_HOST = os.getenv("API_HOST", "0.0.0.0")
    API_PORT = int(os.getenv("API_PORT", "8000"))

    # MLflow
    MLFLOW_TRACKING_URI = os.getenv(
        "MLFLOW_TRACKING_URI", "http://localhost:5000"
    )


settings = Settings()
