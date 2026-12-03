"""Seeded adversarial tests of the SQLite CDC correctness oracle.

These tests do NOT exercise Kafka, Spark, Iceberg or Docker. They independently
verify final state after shuffled delivery, replay, status changes and deletes.
"""

from __future__ import annotations

import random

import pytest

from cdc_lakehouse.events import normalize_event
from cdc_lakehouse.reference import ReferenceLakehouse


@pytest.mark.parametrize("seed", [7, 19, 41, 73, 101])
def test_seeded_out_of_order_updates_replays_deletes_and_cash(seed):
    rng = random.Random(seed)
    events = []
    expected = {"customers": {}, "orders": {}, "payments": {}, "refunds": {}}
    offsets = {table: 0 for table in expected}

    def emit(table, record, operation="u"):
        topic = f"commerce.commerce.{table}"
        offset = offsets[table]
        offsets[table] += 1
        event = normalize_event(topic, 0, offset, {"__op": operation, **record})
        assert event is not None
        events.append(event)
        expected[table][record["id"]] = None if operation == "d" else record.copy()

    for i in range(1, 81):
        emit("customers", {"id": i, "name": f"customer-{i}", "region": "ON", "email": f"{i}@example.test"}, "c")
        emit("orders", {"id": i, "customer_id": i, "status": "placed", "total_cents": i * 100}, "c")
        emit("payments", {"id": i, "order_id": i, "status": "pending", "amount_cents": i * 100}, "c")
        emit("refunds", {"id": i, "order_id": i, "status": "pending", "amount_cents": i * 10}, "c")

    for i in range(1, 81):
        emit("customers", {"id": i, "name": f"customer-{i}", "region": "CA", "email": f"{i}@example.test"})
        emit("payments", {"id": i, "order_id": i, "status": "captured" if i % 2 else "failed", "amount_cents": i * 100})
        emit("refunds", {"id": i, "order_id": i, "status": "completed" if i % 3 == 0 else "pending", "amount_cents": i * 10})
        if i % 5 == 0:
            emit("customers", {"id": i}, "d")
            emit("orders", {"id": i}, "d")

    rng.shuffle(events)
    lake = ReferenceLakehouse()
    try:
        inserted, duplicates = lake.ingest(events)
        assert inserted == len(events) and duplicates == 0
        extra_duplicates = rng.sample(events, 120)
        rng.shuffle(extra_duplicates)
        inserted, duplicates = lake.ingest(extra_duplicates)
        assert inserted == 0 and duplicates == len(extra_duplicates)
        for table, records in expected.items():
            actual = {row["id"]: row for row in lake.rows(table)}
            wanted = {pk: row for pk, row in records.items() if row is not None}
            assert actual == wanted
        captured = sum(row["amount_cents"] for row in expected["payments"].values() if row and row["status"] == "captured")
        refunded = sum(row["amount_cents"] for row in expected["refunds"].values() if row and row["status"] == "completed")
        assert lake.finance() == {"captured_cents": captured, "refunded_cents": refunded, "net_cash_cents": captured - refunded}
        assert [item["region"] for item in lake.history(1)] == ["ON", "CA"]
        assert lake.history(5)[-1]["is_deleted"] == 1
        lake.check_invariants()
    finally:
        lake.close()
