from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass
class Message:
    id: str
    channel: str
    channel_type: str
    body: Any
    headers: dict[str, str] = field(default_factory=dict)
    created_at: datetime | None = None
    status: str = "delivered"

    @classmethod
    def from_api(cls, data: dict[str, Any]) -> Message:
        created = data.get("created_at")
        if isinstance(created, str):
            created = datetime.fromisoformat(created.replace("Z", "+00:00"))
        return cls(
            id=data["id"],
            channel=data["channel"],
            channel_type=data["channel_type"],
            body=data["body"],
            headers=data.get("headers", {}),
            created_at=created,
            status=data.get("status", "delivered"),
        )
