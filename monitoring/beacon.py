import os
import requests
from dotenv import load_dotenv

load_dotenv()

URL = os.environ["SAARTHI_API_URL"]

HEADERS = {
    "apikey": os.environ["SAARTHI_API_KEY"],
    "Content-Type": "application/json"
}


def send_beacon(metrics):
    payload = {
        "action": "hack_beacon",
        "hack": int(os.environ["SAARTHI_HACK_ID"]),
        "team": int(os.environ["SAARTHI_TEAM_ID"]),
        "key": os.environ["SAARTHI_BEACON_KEY"],
        "m": metrics
    }

    response = requests.post(
        URL,
        headers=HEADERS,
        json=payload,
        timeout=5
    )

    print("HTTP STATUS:", response.status_code)
    print("API RESPONSE:", response.text)
    response.raise_for_status()
    return response.text

