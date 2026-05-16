from __future__ import annotations

import logging
import time
from typing import Any, Iterator

import httpx

from broker_client.models import Message

logger = logging.getLogger(__name__)


class BrokerError(Exception):
    """Raised when the broker returns an error response."""


class BrokerClient:
    """
    Python SDK for the message broker REST API.

    Supports automatic reconnection on transient network failures.
    """

    def __init__(
        self,
        base_url: str = "http://localhost:8080",
        timeout: float = 35.0,
        max_retries: int = 3,
        retry_delay: float = 1.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self._client = httpx.Client(base_url=self.base_url, timeout=timeout)

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> BrokerClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        last_error: Exception | None = None
        for attempt in range(self.max_retries):
            try:
                response = self._client.request(method, path, **kwargs)
                if response.status_code >= 500 and attempt < self.max_retries - 1:
                    logger.warning(
                        "Server error %s, retry %s/%s",
                        response.status_code,
                        attempt + 1,
                        self.max_retries,
                    )
                    time.sleep(self.retry_delay * (attempt + 1))
                    continue
                return response
            except (httpx.ConnectError, httpx.ReadTimeout) as exc:
                last_error = exc
                if attempt < self.max_retries - 1:
                    logger.warning(
                        "Connection failed (%s), retry %s/%s",
                        exc,
                        attempt + 1,
                        self.max_retries,
                    )
                    time.sleep(self.retry_delay * (attempt + 1))
                else:
                    raise BrokerError(f"Failed to connect to broker: {exc}") from exc
        if last_error:
            raise BrokerError(f"Request failed after retries: {last_error}") from last_error
        raise BrokerError("Request failed")

    def _raise_for_status(self, response: httpx.Response) -> None:
        if response.is_success or response.status_code == 204:
            return
        detail = response.text
        try:
            detail = response.json().get("detail", detail)
        except Exception:
            pass
        raise BrokerError(f"HTTP {response.status_code}: {detail}")

    def health(self) -> bool:
        response = self._request("GET", "/health")
        return response.status_code == 200

    def create_topic(self, name: str) -> None:
        response = self._request("POST", "/topics", json={"name": name})
        self._raise_for_status(response)

    def create_queue(
        self,
        name: str,
        order: str = "fifo",
        delivery_mode: str = "at_least_once",
    ) -> None:
        response = self._request(
            "POST",
            "/queues",
            json={"name": name, "order": order, "delivery_mode": delivery_mode},
        )
        self._raise_for_status(response)

    def subscribe(
        self, subscriber_id: str, channel: str, channel_type: str
    ) -> None:
        response = self._request(
            "POST",
            "/subscribe",
            json={
                "subscriber_id": subscriber_id,
                "channel": channel,
                "channel_type": channel_type,
            },
        )
        self._raise_for_status(response)

    def publish_topic(
        self, topic: str, body: Any, headers: dict[str, str] | None = None
    ) -> Message:
        response = self._request(
            "POST",
            f"/topics/{topic}/publish",
            json={"body": body, "headers": headers or {}},
        )
        self._raise_for_status(response)
        return Message.from_api(response.json())

    def publish_queue(
        self, queue: str, body: Any, headers: dict[str, str] | None = None
    ) -> Message:
        response = self._request(
            "POST",
            f"/queues/{queue}/publish",
            json={"body": body, "headers": headers or {}},
        )
        self._raise_for_status(response)
        return Message.from_api(response.json())

    def consume(
        self,
        subscriber_id: str,
        channel: str,
        channel_type: str,
        timeout: float = 30.0,
    ) -> Message | None:
        response = self._request(
            "GET",
            "/consume",
            params={
                "subscriber_id": subscriber_id,
                "channel": channel,
                "channel_type": channel_type,
                "timeout": timeout,
            },
            timeout=timeout + 5,
        )
        if response.status_code == 204:
            return None
        self._raise_for_status(response)
        return Message.from_api(response.json())

    def ack(self, message_id: str, subscriber_id: str) -> None:
        response = self._request(
            "POST",
            "/ack",
            json={"message_id": message_id, "subscriber_id": subscriber_id},
        )
        self._raise_for_status(response)

    def nack(self, message_id: str, subscriber_id: str) -> None:
        response = self._request(
            "POST",
            "/nack",
            json={"message_id": message_id, "subscriber_id": subscriber_id},
        )
        self._raise_for_status(response)

    def listen(
        self,
        subscriber_id: str,
        channel: str,
        channel_type: str,
        poll_timeout: float = 30.0,
        auto_ack: bool = True,
    ) -> Iterator[Message]:
        """Continuously yield messages until interrupted."""
        while True:
            msg = self.consume(subscriber_id, channel, channel_type, poll_timeout)
            if msg is None:
                continue
            yield msg
            if auto_ack:
                self.ack(msg.id, subscriber_id)
