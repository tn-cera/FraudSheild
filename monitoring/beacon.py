import os
import requests
from dotenv import load_dotenv

load_dotenv()

def send_beacon(metrics):
    url = os.environ["SAARTHI_API_URL"]
    headers = {
        "apikey": os.environ["SAARTHI_API_KEY"],
        "Content-Type": "application/json"
    }
    payload = {
        "action": "hack_beacon",
        "hack": int(os.environ["SAARTHI_HACK_ID"]),
        "team": int(os.environ["SAARTHI_TEAM_ID"]),
        "key": os.environ["SAARTHI_BEACON_KEY"],
        "m": metrics
    }

    response = requests.post(
        url,
        headers=headers,
        json=payload,
        timeout=5
    )

    print("HTTP STATUS:", response.status_code)
    print("API RESPONSE:", response.text)
    response.raise_for_status()
    return response.text

