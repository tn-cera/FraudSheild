import asyncio
import json
import time
import uuid
import math
import os
import sqlite3

from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import redis.asyncio as redis

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from confluent_kafka import Producer

r = redis.Redis(
    host="localhost",
    port=6379,
    decode_responses=True
)

METRICS = "fraudshield:telemetry"

clients = {}
latencies = deque(maxlen=1000)

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,
    "acks": "all"
})

FEEDBACK_DB = "data/feedback/analyst_labels.db"


def persist_feedback(record):
    os.makedirs(os.path.dirname(FEEDBACK_DB), exist_ok=True)
    db = sqlite3.connect(FEEDBACK_DB)
    db.execute(
        """
        CREATE TABLE IF NOT EXISTS analyst_labels (
            txn_id TEXT PRIMARY KEY,
            payload TEXT NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    db.execute(
        """
        INSERT INTO analyst_labels (txn_id, payload, created_at)
        VALUES (?, ?, ?)
        ON CONFLICT(txn_id) DO UPDATE SET
            payload=excluded.payload,
            created_at=excluded.created_at
        """,
        (
            record["txn_id"],
            json.dumps(record),
            record["feedback_at"]
        )
    )
    db.commit()
    db.close()


async def broadcast(payload):
    async def send(ws, state):
        data = json.loads(payload)

        if state["view"] == "customer":
            if data["payer_vpa"] != state["payer"]:
                return

        txn_id = data["txn_id"]
        state["pending"][txn_id] = data

        if len(state["pending"]) > 1000:
            oldest = next(iter(state["pending"]))
            state["pending"].pop(oldest, None)

        try:
            await asyncio.wait_for(
                ws.send_text(payload), timeout=2
            )
        except Exception:
            clients.pop(ws, None)

    await asyncio.gather(
        *(send(ws, state)
          for ws, state in list(clients.items()))
    )

    await r.hset(METRICS, "ws_clients", len(clients))


async def redis_listener():
    while True:
        try:
            async with r.pubsub() as pubsub:
                await pubsub.subscribe("fraudshield:live")

                async for message in pubsub.listen():
                    if message["type"] == "message":
                        await broadcast(message["data"])

        except asyncio.CancelledError:
            raise
        except Exception as error:
            print("Redis listener error:", error)
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(app):
    await r.hset(METRICS, mapping={
        "ws_clients": 0,
        "e2e_p95_ms": 0
    })

    task = asyncio.create_task(redis_listener())

    yield

    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    await r.hset(METRICS, "ws_clients", 0)
    await r.aclose()


app = FastAPI(
    title="FraudShield API",
    lifespan=lifespan
)


class Payment(BaseModel):
    payer_vpa: str = Field(min_length=3, max_length=100)
    payee_vpa: str = Field(min_length=3, max_length=100)
    amount: float = Field(gt=0, le=1000000)
    device_id: str = "DEV101"
    ip_city: str = "Pune"


@app.get("/")
@app.get("/customer")
async def customer():
    return FileResponse("frontend/customer.html")


@app.get("/analyst")
async def analyst():
    return FileResponse("frontend/analyst.html")


@app.get("/style.css")
async def stylesheet():
    return FileResponse("frontend/style.css")


@app.get("/api/metrics")
async def metrics():
    return await r.hgetall(METRICS)


@app.get("/api/decisions")
async def decisions():
    records = await r.lrange(
        "fraudshield:recent_decisions", 0, 49
    )
    return [json.loads(x) for x in records]


@app.get("/api/alerts")
async def alerts():
    records = await r.lrange(
        "fraudshield:alerts", 0, 49
    )
    return [json.loads(x) for x in records]


@app.get("/api/decision/{txn_id}")
async def decision(txn_id: str):
    value = await r.get(
        f"fraudshield:decision:{txn_id}"
    )
    return json.loads(value) if value else {
        "decision": "PENDING"
    }


@app.post("/api/payment")
async def payment(payment: Payment):

    txn_id = str(uuid.uuid4())

    event = {
        "txn_id": txn_id,
        **payment.model_dump(),
        "lat": 18.5204,
        "lon": 73.8567,
        "channel": "app",
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }

    def publish():
        errors = []

        def callback(error, message):
            if error:
                errors.append(str(error))

        producer.produce(
            "upi_txn",
            key=payment.payer_vpa,
            value=json.dumps(event),
            callback=callback
        )

        remaining = producer.flush(5)

        if remaining or errors:
            raise RuntimeError(
                "Kafka delivery failed"
            )

    await asyncio.to_thread(publish)

    return {
        "txn_id": txn_id,
        "decision": "PENDING"
    }


@app.websocket("/ws/{view}")
async def websocket_endpoint(ws: WebSocket, view: str):

    if view not in ("customer", "analyst"):
        await ws.close(code=1008)
        return

    await ws.accept()

    clients[ws] = {
        "view": view,
        "payer": ws.query_params.get("payer", ""),
        "pending": {}
    }

    await r.hset(METRICS, "ws_clients", len(clients))

    try:
        while True:
            message = await ws.receive_json()

            if message.get("type") != "ack":
                continue

            state = clients.get(ws)

            if not state:
                break

            data = state["pending"].pop(
                message.get("txn_id"), None
            )

            if not data:
                continue

            timestamp = data.get("event_timestamp")

            try:
                if isinstance(timestamp, (int, float)):
                    event_time = float(timestamp)
                else:
                    event_time = datetime.fromisoformat(
                        timestamp.replace("Z", "+00:00")
                    ).timestamp()

                latency = (time.time() - event_time) * 1000

                if latency >= 0:
                    latencies.append(latency)

                    ordered = sorted(latencies)
                    index = math.ceil(len(ordered) * 0.95) - 1

                    await r.hset(
                        METRICS,
                        "e2e_p95_ms",
                        round(ordered[index], 3)
                    )

            except (TypeError, ValueError, AttributeError):
                pass

    except WebSocketDisconnect:
        pass

    finally:
        clients.pop(ws, None)
        await r.hset(
            METRICS, "ws_clients", len(clients)
        )

class AnalystFeedback(BaseModel):
    txn_id: str
    label: int = Field(ge=0, le=1)


@app.post("/api/feedback")
async def submit_feedback(feedback: AnalystFeedback):
    from fastapi import HTTPException

    raw = await r.get(
        f"fraudshield:decision:{feedback.txn_id}"
    )

    if not raw:
        raise HTTPException(
            status_code=404,
            detail="Transaction not found"
        )

    original = json.loads(raw)

    record = {
        **original,
        "feedback_id": str(uuid.uuid4()),
        "analyst_label": feedback.label,
        "feedback_type": (
            "CONFIRMED_FRAUD"
            if feedback.label == 1
            else "FALSE_ALARM"
        ),
        "feedback_at": datetime.now(
            timezone.utc
        ).isoformat()
    }

    def publish_feedback():
        errors = []

        def callback(error, message):
            if error:
                errors.append(str(error))

        producer.produce(
            "analyst_feedback",
            key=feedback.txn_id,
            value=json.dumps(record),
            callback=callback
        )

        remaining = producer.flush(5)

        if remaining or errors:
            raise RuntimeError("Feedback delivery failed")

    try:
        await asyncio.to_thread(publish_feedback)
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=str(error)
        )

    await r.hset(
        "fraudshield:feedback",
        feedback.txn_id,
        json.dumps(record)
    )
    await asyncio.to_thread(persist_feedback, record)

    return {
        "status": "SUCCESS",
        "txn_id": feedback.txn_id,
        "label": feedback.label,
        "feedback_type": record["feedback_type"]
    }


@app.get("/api/feedback")
async def get_feedback():
    records = await r.hvals("fraudshield:feedback")
    return [json.loads(record) for record in records]


@app.get("/api/mule-candidates")
async def get_mule_candidates():
    path = "data/gold/mule_candidates.json"
    if not os.path.exists(path):
        return {
            "algorithm_version": "none",
            "nodes": 0,
            "edges": 0,
            "candidate_count": 0,
            "candidates": []
        }
    with open(path, "r", encoding="utf-8") as file:
        return json.load(file)

