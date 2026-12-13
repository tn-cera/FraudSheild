import random
import uuid

from datetime import datetime, timezone


EVENT_TYPES = [
    "login",
    "OTP_fail",
    "SIM_change",
    "new_device",
    "password_reset"
]

EVENT_WEIGHTS = [75, 12, 3, 5, 5]


def generate_app_event():

    user_id = random.randint(1, 10000)

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user{user_id}",
        "event": random.choices(
            EVENT_TYPES,
            weights=EVENT_WEIGHTS,
            k=1
        )[0],
        "device_id": f"DEV{user_id}",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
