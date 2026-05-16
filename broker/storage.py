from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator

from broker.models import DeliveryMode, MessageStatus, QueueOrder, utc_now


class Storage:
    """SQLite-backed persistence for broker state and messages."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _conn(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._conn() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS topics (
                    name TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS queues (
                    name TEXT PRIMARY KEY,
                    queue_order TEXT NOT NULL DEFAULT 'fifo',
                    delivery_mode TEXT NOT NULL DEFAULT 'at_least_once',
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS subscriptions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    subscriber_id TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    channel_type TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE(subscriber_id, channel, channel_type)
                );

                CREATE TABLE IF NOT EXISTS messages (
                    id TEXT PRIMARY KEY,
                    channel TEXT NOT NULL,
                    channel_type TEXT NOT NULL,
                    body TEXT NOT NULL,
                    headers TEXT NOT NULL DEFAULT '{}',
                    status TEXT NOT NULL DEFAULT 'pending',
                    created_at TEXT NOT NULL,
                    sequence_num INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS deliveries (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    message_id TEXT NOT NULL,
                    subscriber_id TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    delivered_at TEXT,
                    acked_at TEXT,
                    FOREIGN KEY (message_id) REFERENCES messages(id) ON DELETE CASCADE,
                    UNIQUE(message_id, subscriber_id)
                );

                CREATE INDEX IF NOT EXISTS idx_messages_channel
                    ON messages(channel, channel_type, status);
                CREATE INDEX IF NOT EXISTS idx_deliveries_subscriber
                    ON deliveries(subscriber_id, status);
                """
            )

    def create_topic(self, name: str) -> None:
        with self._conn() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO topics (name, created_at) VALUES (?, ?)",
                (name, utc_now().isoformat()),
            )

    def create_queue(
        self,
        name: str,
        order: QueueOrder = QueueOrder.FIFO,
        delivery_mode: DeliveryMode = DeliveryMode.AT_LEAST_ONCE,
    ) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO queues (name, queue_order, delivery_mode, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (name, order.value, delivery_mode.value, utc_now().isoformat()),
            )

    def delete_topic(self, name: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM topics WHERE name = ?", (name,))
            conn.execute(
                "DELETE FROM messages WHERE channel = ? AND channel_type = 'topic'",
                (name,),
            )
            return cur.rowcount > 0

    def delete_queue(self, name: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute("DELETE FROM queues WHERE name = ?", (name,))
            conn.execute(
                "DELETE FROM messages WHERE channel = ? AND channel_type = 'queue'",
                (name,),
            )
            return cur.rowcount > 0

    def list_topics(self) -> list[str]:
        with self._conn() as conn:
            rows = conn.execute("SELECT name FROM topics ORDER BY name").fetchall()
            return [r["name"] for r in rows]

    def list_queues(self) -> list[dict[str, Any]]:
        with self._conn() as conn:
            rows = conn.execute(
                "SELECT name, queue_order, delivery_mode FROM queues ORDER BY name"
            ).fetchall()
            return [dict(r) for r in rows]

    def topic_exists(self, name: str) -> bool:
        with self._conn() as conn:
            row = conn.execute("SELECT 1 FROM topics WHERE name = ?", (name,)).fetchone()
            return row is not None

    def queue_exists(self, name: str) -> bool:
        with self._conn() as conn:
            row = conn.execute("SELECT 1 FROM queues WHERE name = ?", (name,)).fetchone()
            return row is not None

    def get_queue_meta(self, name: str) -> dict[str, Any] | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT name, queue_order, delivery_mode FROM queues WHERE name = ?",
                (name,),
            ).fetchone()
            return dict(row) if row else None

    def add_subscription(
        self, subscriber_id: str, channel: str, channel_type: str
    ) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO subscriptions
                (subscriber_id, channel, channel_type, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (subscriber_id, channel, channel_type, utc_now().isoformat()),
            )

    def remove_subscription(
        self, subscriber_id: str, channel: str, channel_type: str
    ) -> bool:
        with self._conn() as conn:
            cur = conn.execute(
                """
                DELETE FROM subscriptions
                WHERE subscriber_id = ? AND channel = ? AND channel_type = ?
                """,
                (subscriber_id, channel, channel_type),
            )
            return cur.rowcount > 0

    def get_subscribers(self, channel: str, channel_type: str) -> list[str]:
        with self._conn() as conn:
            rows = conn.execute(
                """
                SELECT subscriber_id FROM subscriptions
                WHERE channel = ? AND channel_type = ?
                """,
                (channel, channel_type),
            ).fetchall()
            return [r["subscriber_id"] for r in rows]

    def count_subscribers(self, channel: str, channel_type: str) -> int:
        with self._conn() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM subscriptions
                WHERE channel = ? AND channel_type = ?
                """,
                (channel, channel_type),
            ).fetchone()
            return int(row["cnt"])

    def count_pending_messages(self, channel: str, channel_type: str) -> int:
        with self._conn() as conn:
            row = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM messages
                WHERE channel = ? AND channel_type = ? AND status = 'pending'
                """,
                (channel, channel_type),
            ).fetchone()
            return int(row["cnt"])

    def store_message(
        self,
        message_id: str,
        channel: str,
        channel_type: str,
        body: Any,
        headers: dict[str, str],
        sequence_num: int = 0,
    ) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                INSERT INTO messages
                (id, channel, channel_type, body, headers, status, created_at, sequence_num)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    message_id,
                    channel,
                    channel_type,
                    json.dumps(body, ensure_ascii=False),
                    json.dumps(headers),
                    MessageStatus.PENDING.value,
                    utc_now().isoformat(),
                    sequence_num,
                ),
            )

    def create_delivery(self, message_id: str, subscriber_id: str) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO deliveries
                (message_id, subscriber_id, status, delivered_at)
                VALUES (?, ?, 'pending', ?)
                """,
                (message_id, subscriber_id, utc_now().isoformat()),
            )

    def delivery_exists(self, message_id: str, subscriber_id: str) -> bool:
        with self._conn() as conn:
            row = conn.execute(
                """
                SELECT 1 FROM deliveries
                WHERE message_id = ? AND subscriber_id = ?
                """,
                (message_id, subscriber_id),
            ).fetchone()
            return row is not None

    def is_delivery_acked(self, message_id: str, subscriber_id: str) -> bool:
        with self._conn() as conn:
            row = conn.execute(
                """
                SELECT status FROM deliveries
                WHERE message_id = ? AND subscriber_id = ?
                """,
                (message_id, subscriber_id),
            ).fetchone()
            return row is not None and row["status"] == "acked"

    def mark_delivery(self, message_id: str, subscriber_id: str) -> None:
        with self._conn() as conn:
            conn.execute(
                """
                UPDATE deliveries SET status = 'delivered', delivered_at = ?
                WHERE message_id = ? AND subscriber_id = ?
                """,
                (utc_now().isoformat(), message_id, subscriber_id),
            )

    def ack_delivery(self, message_id: str, subscriber_id: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute(
                """
                UPDATE deliveries SET status = 'acked', acked_at = ?
                WHERE message_id = ? AND subscriber_id = ? AND status != 'acked'
                """,
                (utc_now().isoformat(), message_id, subscriber_id),
            )
            if cur.rowcount == 0:
                return False
            pending = conn.execute(
                """
                SELECT COUNT(*) AS cnt FROM deliveries
                WHERE message_id = ? AND status != 'acked'
                """,
                (message_id,),
            ).fetchone()
            if int(pending["cnt"]) == 0:
                conn.execute(
                    "UPDATE messages SET status = 'acked' WHERE id = ?",
                    (message_id,),
                )
            return True

    def next_topic_message(
        self, channel: str, subscriber_id: str
    ) -> dict[str, Any] | None:
        with self._conn() as conn:
            rows = conn.execute(
                """
                SELECT m.* FROM messages m
                WHERE m.channel = ? AND m.channel_type = 'topic'
                AND NOT EXISTS (
                    SELECT 1 FROM deliveries d
                    WHERE d.message_id = m.id
                    AND d.subscriber_id = ?
                    AND d.status = 'acked'
                )
                ORDER BY m.created_at ASC
                LIMIT 1
                """,
                (channel, subscriber_id),
            ).fetchall()
            if not rows:
                return None
            return self._row_to_message(dict(rows[0]))

    def next_queue_message(
        self, channel: str, subscriber_id: str, order: QueueOrder
    ) -> dict[str, Any] | None:
        order_clause = "m.created_at ASC" if order == QueueOrder.FIFO else "m.created_at DESC"
        with self._conn() as conn:
            row = conn.execute(
                f"""
                SELECT m.* FROM messages m
                WHERE m.channel = ? AND m.channel_type = 'queue'
                AND m.status = 'pending'
                AND NOT EXISTS (
                    SELECT 1 FROM deliveries d
                    WHERE d.message_id = m.id
                    AND d.subscriber_id != ?
                    AND d.status IN ('delivered', 'acked')
                )
                AND NOT EXISTS (
                    SELECT 1 FROM deliveries d
                    WHERE d.message_id = m.id
                    AND d.subscriber_id = ?
                    AND d.status = 'acked'
                )
                ORDER BY {order_clause}
                LIMIT 1
                """,
                (channel, subscriber_id, subscriber_id),
            ).fetchone()
            if not row:
                return None
            return self._row_to_message(dict(row))

    def _row_to_message(self, row: dict[str, Any]) -> dict[str, Any]:
        return {
            "id": row["id"],
            "channel": row["channel"],
            "channel_type": row["channel_type"],
            "body": json.loads(row["body"]),
            "headers": json.loads(row["headers"]),
            "status": row["status"],
            "created_at": datetime.fromisoformat(row["created_at"]),
        }

    def get_message_channel(self, message_id: str) -> dict[str, str] | None:
        with self._conn() as conn:
            row = conn.execute(
                "SELECT channel, channel_type FROM messages WHERE id = ?",
                (message_id,),
            ).fetchone()
            return dict(row) if row else None

    def remove_delivery(self, message_id: str, subscriber_id: str) -> bool:
        with self._conn() as conn:
            cur = conn.execute(
                """
                DELETE FROM deliveries
                WHERE message_id = ? AND subscriber_id = ?
                """,
                (message_id, subscriber_id),
            )
            return cur.rowcount > 0

    def next_sequence(self, channel: str, channel_type: str) -> int:
        with self._conn() as conn:
            row = conn.execute(
                """
                SELECT COALESCE(MAX(sequence_num), 0) + 1 AS next_seq
                FROM messages WHERE channel = ? AND channel_type = ?
                """,
                (channel, channel_type),
            ).fetchone()
            return int(row["next_seq"])
