#!/usr/bin/env python3
"""Demo subscriber — competing consumer for a queue (each message to one worker)."""

from __future__ import annotations

import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "sdk"))

from broker_client import BrokerClient, BrokerError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [QUEUE-SUB-%(name)s] %(levelname)s %(message)s",
)
log = logging.getLogger("queue-subscriber")

BROKER_URL = os.environ.get("BROKER_URL", "http://localhost:8080")
QUEUE = os.environ.get("QUEUE_NAME", "tasks")
SUBSCRIBER_ID = os.environ.get("SUBSCRIBER_ID", "queue-worker-1")


def main() -> None:
    log.info(
        "Starting queue worker id=%s queue=%s broker=%s",
        SUBSCRIBER_ID,
        QUEUE,
        BROKER_URL,
    )
    with BrokerClient(BROKER_URL) as client:
        while not client.health():
            log.warning("Waiting for broker...")
            import time

            time.sleep(2)

        try:
            client.subscribe(SUBSCRIBER_ID, QUEUE, "queue")
            log.info("Subscribed to queue '%s'", QUEUE)
        except BrokerError as exc:
            log.error("Subscribe failed: %s", exc)
            sys.exit(1)

        for msg in client.listen(SUBSCRIBER_ID, QUEUE, "queue", auto_ack=True):
            log.info(
                "Processing task id=%s body=%s",
                msg.id,
                msg.body,
            )


if __name__ == "__main__":
    main()
