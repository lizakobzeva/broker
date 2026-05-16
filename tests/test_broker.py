"""Integration tests for the message broker."""

from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest

import httpx

# Run broker in-process via TestClient would be better, but we test engine directly
from broker.core import BrokerEngine
from broker.models import DeliveryMode, QueueOrder
from broker.storage import Storage


class BrokerEngineTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.tmp.close()
        self.storage = Storage(self.tmp.name)
        self.engine = BrokerEngine(self.storage)

    def tearDown(self) -> None:
        os.unlink(self.tmp.name)

    def test_topic_fanout(self) -> None:
        self.engine.create_topic("news")
        self.engine.subscribe("sub-a", "news", "topic")
        self.engine.subscribe("sub-b", "news", "topic")
        self.engine.publish_topic("news", {"text": "hello"})

        msg_a = self.engine.consume("sub-a", "news", "topic", timeout=1)
        msg_b = self.engine.consume("sub-b", "news", "topic", timeout=1)

        self.assertIsNotNone(msg_a)
        self.assertIsNotNone(msg_b)
        self.assertEqual(msg_a.id, msg_b.id)
        self.engine.ack(msg_a.id, "sub-a")
        self.engine.ack(msg_b.id, "sub-b")

    def test_queue_fifo_competing(self) -> None:
        self.engine.create_queue("jobs", QueueOrder.FIFO)
        self.engine.subscribe("w1", "jobs", "queue")
        self.engine.subscribe("w2", "jobs", "queue")

        self.engine.publish_queue("jobs", {"n": 1})
        self.engine.publish_queue("jobs", {"n": 2})

        m1 = self.engine.consume("w1", "jobs", "queue", timeout=1)
        m2 = self.engine.consume("w2", "jobs", "queue", timeout=1)

        self.assertIsNotNone(m1)
        self.assertIsNotNone(m2)
        self.assertNotEqual(m1.id, m2.id)
        self.assertEqual(m1.body["n"], 1)
        self.assertEqual(m2.body["n"], 2)

    def test_persistence_after_restart(self) -> None:
        self.engine.create_topic("persist")
        self.engine.subscribe("s1", "persist", "topic")
        self.engine.publish_topic("persist", {"v": 42})

        engine2 = BrokerEngine(Storage(self.tmp.name))
        msg = engine2.consume("s1", "persist", "topic", timeout=1)
        self.assertIsNotNone(msg)
        self.assertEqual(msg.body["v"], 42)


class ApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from fastapi.testclient import TestClient
        from broker.api import app, engine, lifespan
        import broker.api as api_module

        cls.tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        cls.tmp.close()
        os.environ["BROKER_DB_PATH"] = cls.tmp.name

        cls.client = TestClient(app)
        api_module.engine = BrokerEngine(Storage(cls.tmp.name))

    @classmethod
    def tearDownClass(cls) -> None:
        os.unlink(cls.tmp.name)

    def test_health(self) -> None:
        r = self.client.get("/health")
        self.assertEqual(r.status_code, 200)

    def test_publish_consume_ack(self) -> None:
        self.client.post("/topics", json={"name": "t1"})
        self.client.post(
            "/subscribe",
            json={"subscriber_id": "u1", "channel": "t1", "channel_type": "topic"},
        )
        pub = self.client.post("/topics/t1/publish", json={"body": {"x": 1}})
        self.assertEqual(pub.status_code, 200)

        msg = self.client.get(
            "/consume",
            params={
                "subscriber_id": "u1",
                "channel": "t1",
                "channel_type": "topic",
                "timeout": 2,
            },
        )
        self.assertEqual(msg.status_code, 200)
        mid = msg.json()["id"]
        ack = self.client.post(
            "/ack", json={"message_id": mid, "subscriber_id": "u1"}
        )
        self.assertEqual(ack.status_code, 200)


if __name__ == "__main__":
    unittest.main()
