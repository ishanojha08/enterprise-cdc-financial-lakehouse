"""Deterministic source-event scenarios including update, refund and delete."""
from __future__ import annotations

import json
from collections import defaultdict

from .events import CDCEvent, normalize_event

TOPIC_PREFIX = "commerce.commerce"


def scenario() -> list[CDCEvent]:
    raw = [
        ("customers", {"id": 1, "name": "Avery", "region": "CA", "email": "avery@example.test"}, "c"),
        ("customers", {"id": 2, "name": "River", "region": "AZ", "email": "river@example.test"}, "c"),
        ("orders", {"id": 101, "customer_id": 1, "status": "placed", "total_cents": 4000}, "c"),
        ("payments", {"id": 501, "order_id": 101, "status": "captured", "amount_cents": 4000}, "c"),
        ("customers", {"id": 1, "name": "Avery", "region": "NY", "email": "avery@example.test"}, "u"),
        ("orders", {"id": 101, "customer_id": 1, "status": "partially_refunded", "total_cents": 4000}, "u"),
        ("refunds", {"id": 701, "order_id": 101, "status": "completed", "amount_cents": 1000}, "c"),
        ("customers", {"id": 2, "name": "River", "region": "AZ", "email": "river@example.test"}, "d"),
    ]
    offsets: defaultdict[str, int] = defaultdict(int)
    result = []
    for table, record, operation in raw:
        topic = f"{TOPIC_PREFIX}.{table}"
        position = offsets[table]
        offsets[table] += 1
        event = normalize_event(topic, 0, position, json.dumps({"__op": operation, **record}), position * 1000)
        assert event is not None
        result.append(event)
    return result
