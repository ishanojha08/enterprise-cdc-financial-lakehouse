"""Defensive normalization of PostgreSQL Debezium events.

This module supports both the standard Debezium envelope and the flattened
ExtractNewRecordState representation used by the Docker integration. Tombstone
messages are intentionally ignored; delete rewrite records carry deletions.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

TABLES = frozenset({"customers", "orders", "payments", "refunds"})


class InvalidEvent(ValueError):
    """Raised for malformed or unsupported CDC data."""


@dataclass(frozen=True)
class CDCEvent:
    topic: str
    partition: int
    offset: int
    table: str
    pk: int
    operation: str  # r, c, u, d
    record: dict[str, Any] | None
    timestamp_ms: int

    @property
    def event_id(self) -> str:
        return f"{self.topic}:{self.partition}:{self.offset}"


def _parse_json(message: str | dict[str, Any] | None) -> dict[str, Any] | None:
    if message is None:
        return None
    try:
        obj = json.loads(message) if isinstance(message, str) else message
    except (ValueError, TypeError) as exc:
        raise InvalidEvent("invalid JSON") from exc
    if obj is None:
        return None
    if not isinstance(obj, dict):
        raise InvalidEvent("event must be a JSON object")
    return obj


def normalize_event(
    topic: str,
    partition: int,
    offset: int,
    payload: str | dict[str, Any] | None,
    timestamp_ms: int = 0,
) -> CDCEvent | None:
    """Normalize an event; return None for Kafka compaction tombstones.

    The topic must end in a known table name. Each key must be routed to one
    Kafka partition so offsets are comparable per entity within that topic.
    """
    if partition < 0 or offset < 0:
        raise InvalidEvent("negative partition or offset")
    table = topic.rsplit(".", 1)[-1]
    if table not in TABLES:
        raise InvalidEvent(f"unsupported topic/table: {topic}")
    message = _parse_json(payload)
    if message is None:
        return None
    if "payload" in message and "op" not in message and "__op" not in message:
        message = message["payload"]
        if message is None:
            return None
        if not isinstance(message, dict):
            raise InvalidEvent("invalid Debezium payload")

    if "op" in message and ("after" in message or "before" in message):
        op = str(message["op"])
        record = message.get("before") if op == "d" else message.get("after")
    else:
        op = str(message.get("__op", "d" if str(message.get("__deleted", "false")).lower() == "true" else "u"))
        record = {k: v for k, v in message.items() if not k.startswith("__")}
    if op not in {"r", "c", "u", "d"}:
        raise InvalidEvent(f"unsupported operation: {op}")
    if not isinstance(record, dict):
        raise InvalidEvent("CDC event is missing its row image")
    try:
        pk = int(record["id"])
    except (KeyError, ValueError, TypeError) as exc:
        raise InvalidEvent("row is missing integer id") from exc
    if pk <= 0:
        raise InvalidEvent("id must be positive")
    return CDCEvent(topic, partition, offset, table, pk, op, None if op == "d" else record, timestamp_ms)
