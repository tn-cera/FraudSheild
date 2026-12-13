from datetime import datetime
from typing import Literal
from pydantic import BaseModel, Field


class Transaction(BaseModel):
    txn_id: str
    payer_vpa: str
    payee_vpa: str
    amount: float = Field(gt=0)
    device_id: str
    ip_city: str
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    channel: Literal["app", "QR", "collect"]
    timestamp: datetime
    is_fraud: int = Field(ge=0, le=1)
