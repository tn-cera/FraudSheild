import os
import redis
from dotenv import load_dotenv

load_dotenv()

client = redis.Redis(
    host=os.getenv("REDIS_HOST", "localhost"),
    port=int(os.getenv("REDIS_PORT", "6379")),
    decode_responses=True
)

METRICS_KEY = "fraudshield:telemetry"


def set_metric(name, value):
    client.hset(METRICS_KEY, name, value)


def increment_metric(name, value=1):
    client.hincrby(METRICS_KEY, name, value)


def get_metrics():
    return {
        key: float(value)
        for key, value in client.hgetall(METRICS_KEY).items()
    }
