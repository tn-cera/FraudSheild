from datetime import datetime
from typing import Literal
from pydantic import BaseModel


class AppEvent(BaseModel):
    event_id: str
    user_id: str
    event: Literal[
        "login",
        "OTP_fail",
        "SIM_change",
        "new_device",
        "password_reset"
    ]
    device_id: str
    timestamp: datetime
