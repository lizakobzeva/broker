#!/usr/bin/env python3
"""Demo subscriber — fan-out consumer for a topic (all subscribers get each message)."""

from __future__ import annotations

import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "sdk"))

from broker_client import BrokerClient, BrokerError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [TOPIC-SUB-%(name)s] %(levelname)s %(message)s",
)
log = logging.getLogger("topic-subscriber")

BROKER_URL = os.environ.get("BROKER_URL", "http://localhost:8080")
TOPIC = os.environ.get("TOPIC_NAME", "events")
SUBSCRIBER_ID = os.environ.get("SUBSCRIBER_ID", "topic-subscriber-1")


def main() -> None:
    log.info(
        "Starting topic subscriber id=%s topic=%s broker=%s",
        SUBSCRIBER_ID,
        TOPIC,
        BROKER_URL,
    )
    with BrokerClient(BROKER_URL) as client:
        while not client.health():
            log.warning("Waiting for broker...")
            import time

            time.sleep(2)

        try:
            client.subscribe(SUBSCRIBER_ID, TOPIC, "topic")
            log.info("Subscribed to topic '%s'", TOPIC)
        except BrokerError as exc:
            log.error("Subscribe failed: %s", exc)
            sys.exit(1)

        for msg in client.listen(SUBSCRIBER_ID, TOPIC, "topic", auto_ack=True):
            log.info(
                "Received message id=%s headers=%s body=%s",
                msg.id,
                msg.headers,
                msg.body,
            )


if __name__ == "__main__":
    main()
