#!/usr/bin/env python3
"""Demo publisher microservice — sends events to topic and queue."""

from __future__ import annotations

import logging
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "sdk"))

from broker_client import BrokerClient, BrokerError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PUBLISHER] %(levelname)s %(message)s",
)
log = logging.getLogger("publisher")

BROKER_URL = os.environ.get("BROKER_URL", "http://localhost:8080")
TOPIC = os.environ.get("TOPIC_NAME", "events")
QUEUE = os.environ.get("QUEUE_NAME", "tasks")
INTERVAL = float(os.environ.get("PUBLISH_INTERVAL", "2"))


def setup_channels(client: BrokerClient) -> None:
    for name, creator, label in [
        (TOPIC, client.create_topic, "topic"),
        (QUEUE, client.create_queue, "queue"),
    ]:
        try:
            creator(name)
            log.info("Created %s '%s'", label, name)
        except BrokerError as exc:
            if "409" in str(exc) or "already" in str(exc).lower():
                log.info("%s '%s' already exists", label.capitalize(), name)
            else:
                log.debug("Channel may exist: %s", exc)


def main() -> None:
    log.info("Starting publisher, broker=%s", BROKER_URL)
    with BrokerClient(BROKER_URL) as client:
        if not client.health():
            log.error("Broker is not reachable at %s", BROKER_URL)
            sys.exit(1)

        setup_channels(client)
        counter = 0

        while True:
            counter += 1
            payload = {
                "event": "order.created",
                "sequence": counter,
                "payload": {"order_id": f"ORD-{counter:04d}", "amount": counter * 10.5},
            }

            try:
                topic_msg = client.publish_topic(
                    TOPIC, payload, headers={"source": "publisher"}
                )
                log.info(
                    "Published to topic '%s': id=%s body=%s",
                    TOPIC,
                    topic_msg.id,
                    payload,
                )

                queue_msg = client.publish_queue(
                    QUEUE,
                    {"task": "process_order", "order_id": payload["payload"]["order_id"]},
                    headers={"priority": "normal"},
                )
                log.info(
                    "Published to queue '%s': id=%s",
                    QUEUE,
                    queue_msg.id,
                )
            except BrokerError as exc:
                log.error("Publish failed: %s", exc)

            time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
