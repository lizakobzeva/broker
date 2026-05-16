from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional
from uuid import uuid4

from pydantic import BaseModel, Field


class QueueOrder(str, Enum):
    FIFO = "fifo"
    LIFO = "lifo"


class DeliveryMode(str, Enum):
    AT_LEAST_ONCE = "at_least_once"
    EXACTLY_ONCE = "exactly_once"


class MessageStatus(str, Enum):
    PENDING = "pending"
    DELIVERED = "delivered"
    ACKED = "acked"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def new_id() -> str:
    return str(uuid4())


class TopicCreate(BaseModel):
    name: str = Field(min_length=1, max_length=128)


class QueueCreate(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    order: QueueOrder = QueueOrder.FIFO
    delivery_mode: DeliveryMode = DeliveryMode.AT_LEAST_ONCE


class PublishRequest(BaseModel):
    body: Any
    headers: dict[str, str] = Field(default_factory=dict)


class SubscribeRequest(BaseModel):
    subscriber_id: str = Field(min_length=1, max_length=128)
    channel: str = Field(min_length=1, max_length=128)
    channel_type: str = Field(pattern="^(topic|queue)$")


class AckRequest(BaseModel):
    message_id: str
    subscriber_id: str


class MessageOut(BaseModel):
    id: str
    channel: str
    channel_type: str
    body: Any
    headers: dict[str, str]
    created_at: datetime
    status: MessageStatus


class ChannelInfo(BaseModel):
    name: str
    channel_type: str
    order: Optional[QueueOrder] = None
    delivery_mode: Optional[DeliveryMode] = None
    subscriber_count: int = 0
    pending_messages: int = 0
