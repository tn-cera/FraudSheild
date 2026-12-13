from enum import Enum


class TransactionStatus(str, Enum):

    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    PENDING = "PENDING"


class FraudDecision(str, Enum):

    ALLOW = "ALLOW"
    REVIEW = "REVIEW"
    BLOCK = "BLOCK"


class RiskLevel(str, Enum):

    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class PipelineLayer(str, Enum):

    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"
