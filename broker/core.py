from __future__ import annotations

import threading
import time
from typing import Any

from broker.models import (
    ChannelInfo,
    DeliveryMode,
    MessageOut,
    MessageStatus,
    QueueOrder,
    new_id,
    utc_now,
)
from broker.storage import Storage


class BrokerEngine:
    """Coordinates pub/sub and queue delivery with long-poll notifications."""

    def __init__(self, storage: Storage) -> None:
        self.storage = storage
        self._lock = threading.RLock()
        self._waiters: dict[tuple[str, str, str], threading.Condition] = {}

    def _notify(
        self, channel: str, channel_type: str, subscriber_id: str | None = None
    ) -> None:
        if subscriber_id:
            key = (channel, channel_type, subscriber_id)
            cond = self._waiters.get(key)
            if cond:
                with cond:
                    cond.notify_all()
            return
        prefix = (channel, channel_type)
        for key, cond in list(self._waiters.items()):
            if key[:2] == prefix:
                with cond:
                    cond.notify_all()

    def _get_waiter(
        self, channel: str, channel_type: str, subscriber_id: str
    ) -> threading.Condition:
        key = (channel, channel_type, subscriber_id)
        with self._lock:
            if key not in self._waiters:
                self._waiters[key] = threading.Condition(self._lock)
            return self._waiters[key]

    def create_topic(self, name: str) -> None:
        with self._lock:
            self.storage.create_topic(name)

    def create_queue(
        self,
        name: str,
        order: QueueOrder = QueueOrder.FIFO,
        delivery_mode: DeliveryMode = DeliveryMode.AT_LEAST_ONCE,
    ) -> None:
        with self._lock:
            self.storage.create_queue(name, order, delivery_mode)

    def delete_topic(self, name: str) -> bool:
        with self._lock:
            return self.storage.delete_topic(name)

    def delete_queue(self, name: str) -> bool:
        with self._lock:
            return self.storage.delete_queue(name)

    def list_channels(self) -> list[ChannelInfo]:
        result: list[ChannelInfo] = []
        for name in self.storage.list_topics():
            result.append(
                ChannelInfo(
                    name=name,
                    channel_type="topic",
                    subscriber_count=self.storage.count_subscribers(name, "topic"),
                    pending_messages=self.storage.count_pending_messages(name, "topic"),
                )
            )
        for q in self.storage.list_queues():
            result.append(
                ChannelInfo(
                    name=q["name"],
                    channel_type="queue",
                    order=QueueOrder(q["queue_order"]),
                    delivery_mode=DeliveryMode(q["delivery_mode"]),
                    subscriber_count=self.storage.count_subscribers(q["name"], "queue"),
                    pending_messages=self.storage.count_pending_messages(
                        q["name"], "queue"
                    ),
                )
            )
        return result

    def subscribe(self, subscriber_id: str, channel: str, channel_type: str) -> None:
        with self._lock:
            if channel_type == "topic" and not self.storage.topic_exists(channel):
                raise ValueError(f"Topic '{channel}' does not exist")
            if channel_type == "queue" and not self.storage.queue_exists(channel):
                raise ValueError(f"Queue '{channel}' does not exist")
            self.storage.add_subscription(subscriber_id, channel, channel_type)

    def unsubscribe(self, subscriber_id: str, channel: str, channel_type: str) -> bool:
        with self._lock:
            return self.storage.remove_subscription(subscriber_id, channel, channel_type)

    def publish_topic(
        self, topic: str, body: Any, headers: dict[str, str] | None = None
    ) -> MessageOut:
        headers = headers or {}
        with self._lock:
            if not self.storage.topic_exists(topic):
                raise ValueError(f"Topic '{topic}' does not exist")
            message_id = new_id()
            seq = self.storage.next_sequence(topic, "topic")
            self.storage.store_message(message_id, topic, "topic", body, headers, seq)
            self._notify(topic, "topic")
            return MessageOut(
                id=message_id,
                channel=topic,
                channel_type="topic",
                body=body,
                headers=headers,
                created_at=utc_now(),
                status=MessageStatus.PENDING,
            )

    def publish_queue(
        self, queue: str, body: Any, headers: dict[str, str] | None = None
    ) -> MessageOut:
        headers = headers or {}
        with self._lock:
            if not self.storage.queue_exists(queue):
                raise ValueError(f"Queue '{queue}' does not exist")
            message_id = new_id()
            seq = self.storage.next_sequence(queue, "queue")
            self.storage.store_message(message_id, queue, "queue", body, headers, seq)
            self._notify(queue, "queue")
            return MessageOut(
                id=message_id,
                channel=queue,
                channel_type="queue",
                body=body,
                headers=headers,
                created_at=utc_now(),
                status=MessageStatus.PENDING,
            )

    def consume(
        self,
        subscriber_id: str,
        channel: str,
        channel_type: str,
        timeout: float = 30.0,
    ) -> MessageOut | None:
        deadline = time.monotonic() + timeout
        cond = self._get_waiter(channel, channel_type, subscriber_id)

        while True:
            with self._lock:
                msg = self._try_deliver(subscriber_id, channel, channel_type)
                if msg:
                    return msg

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None

            with cond:
                cond.wait(timeout=min(remaining, 1.0))

    def _try_deliver(
        self, subscriber_id: str, channel: str, channel_type: str
    ) -> MessageOut | None:
        subs = self.storage.get_subscribers(channel, channel_type)
        if subscriber_id not in subs:
            raise ValueError(
                f"Subscriber '{subscriber_id}' is not subscribed to "
                f"{channel_type}/{channel}"
            )

        if channel_type == "topic":
            raw = self.storage.next_topic_message(channel, subscriber_id)
        else:
            meta = self.storage.get_queue_meta(channel)
            if not meta:
                return None
            order = QueueOrder(meta["queue_order"])
            delivery_mode = DeliveryMode(meta["delivery_mode"])
            raw = self.storage.next_queue_message(channel, subscriber_id, order)
            if raw and delivery_mode == DeliveryMode.EXACTLY_ONCE:
                if self.storage.is_delivery_acked(raw["id"], subscriber_id):
                    return None
                if self.storage.delivery_exists(raw["id"], subscriber_id):
                    return None

        if not raw:
            return None

        self.storage.create_delivery(raw["id"], subscriber_id)
        self.storage.mark_delivery(raw["id"], subscriber_id)

        if channel_type == "queue":
            self._notify(channel, channel_type)

        return MessageOut(
            id=raw["id"],
            channel=raw["channel"],
            channel_type=raw["channel_type"],
            body=raw["body"],
            headers=raw["headers"],
            created_at=raw["created_at"],
            status=MessageStatus.DELIVERED,
        )

    def ack(self, message_id: str, subscriber_id: str) -> bool:
        with self._lock:
            ok = self.storage.ack_delivery(message_id, subscriber_id)
            if ok:
                row = self.storage.get_message_channel(message_id)
                if row:
                    self._notify(row["channel"], row["channel_type"])
            return ok

    def nack(self, message_id: str, subscriber_id: str) -> bool:
        with self._lock:
            ok = self.storage.remove_delivery(message_id, subscriber_id)
            if ok:
                row = self.storage.get_message_channel(message_id)
                if row:
                    self._notify(
                        row["channel"], row["channel_type"], subscriber_id
                    )
            return ok
