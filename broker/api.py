from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, HTTPException, Query, Response

from broker.core import BrokerEngine
from broker.models import (
    AckRequest,
    ChannelInfo,
    MessageOut,
    PublishRequest,
    QueueCreate,
    SubscribeRequest,
    TopicCreate,
)
from broker.storage import Storage

DB_PATH = os.environ.get("BROKER_DB_PATH", "./data/broker.db")
engine: BrokerEngine | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global engine
    storage = Storage(DB_PATH)
    engine = BrokerEngine(storage)
    yield


app = FastAPI(
    title="Message Broker",
    description="Pub/Sub message broker with topics, queues, and persistence",
    version="1.0.0",
    lifespan=lifespan,
)


def _eng() -> BrokerEngine:
    if engine is None:
        raise HTTPException(503, "Broker is not initialized")
    return engine


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/channels", response_model=list[ChannelInfo])
def list_channels() -> list[ChannelInfo]:
    return _eng().list_channels()


@app.post("/topics", status_code=201)
def create_topic(req: TopicCreate) -> dict[str, str]:
    _eng().create_topic(req.name)
    return {"name": req.name, "type": "topic"}


@app.delete("/topics/{name}", status_code=204)
def delete_topic(name: str) -> None:
    if not _eng().delete_topic(name):
        raise HTTPException(404, f"Topic '{name}' not found")


@app.post("/queues", status_code=201)
def create_queue(req: QueueCreate) -> dict:
    _eng().create_queue(req.name, req.order, req.delivery_mode)
    return {
        "name": req.name,
        "type": "queue",
        "order": req.order.value,
        "delivery_mode": req.delivery_mode.value,
    }


@app.delete("/queues/{name}", status_code=204)
def delete_queue(name: str) -> None:
    if not _eng().delete_queue(name):
        raise HTTPException(404, f"Queue '{name}' not found")


@app.post("/topics/{name}/publish", response_model=MessageOut)
def publish_topic(name: str, req: PublishRequest) -> MessageOut:
    try:
        return _eng().publish_topic(name, req.body, req.headers)
    except ValueError as e:
        raise HTTPException(404, str(e)) from e


@app.post("/queues/{name}/publish", response_model=MessageOut)
def publish_queue(name: str, req: PublishRequest) -> MessageOut:
    try:
        return _eng().publish_queue(name, req.body, req.headers)
    except ValueError as e:
        raise HTTPException(404, str(e)) from e


@app.post("/subscribe", status_code=201)
def subscribe(req: SubscribeRequest) -> dict[str, str]:
    try:
        _eng().subscribe(req.subscriber_id, req.channel, req.channel_type)
    except ValueError as e:
        raise HTTPException(404, str(e)) from e
    return {
        "subscriber_id": req.subscriber_id,
        "channel": req.channel,
        "channel_type": req.channel_type,
    }


@app.delete("/subscribe")
def unsubscribe(
    subscriber_id: str = Query(...),
    channel: str = Query(...),
    channel_type: str = Query(..., pattern="^(topic|queue)$"),
) -> None:
    if not _eng().unsubscribe(subscriber_id, channel, channel_type):
        raise HTTPException(404, "Subscription not found")


@app.get("/consume", response_model=MessageOut)
def consume(
    subscriber_id: str = Query(...),
    channel: str = Query(...),
    channel_type: str = Query(..., pattern="^(topic|queue)$"),
    timeout: float = Query(30.0, ge=0.1, le=120.0),
) -> MessageOut | Response:
    try:
        msg = _eng().consume(subscriber_id, channel, channel_type, timeout)
    except ValueError as e:
        raise HTTPException(400, str(e)) from e
    if msg is None:
        return Response(status_code=204)
    return msg


@app.post("/ack")
def ack(req: AckRequest) -> dict[str, bool]:
    ok = _eng().ack(req.message_id, req.subscriber_id)
    if not ok:
        raise HTTPException(404, "Delivery not found or already acked")
    return {"acked": True}


@app.post("/nack")
def nack(req: AckRequest) -> dict[str, bool]:
    _eng().nack(req.message_id, req.subscriber_id)
    return {"nacked": True}
