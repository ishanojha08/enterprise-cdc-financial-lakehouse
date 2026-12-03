from pathlib import Path

import pytest

from cdc_lakehouse.demo import scenario
from cdc_lakehouse.events import normalize_event
from cdc_lakehouse.reference import ReferenceLakehouse


@pytest.fixture
def lake():
    instance = ReferenceLakehouse()
    yield instance
    instance.close()


def test_scenario_cash_and_customer_history(lake):
    inserted, duplicates = lake.ingest(scenario())
    assert inserted == 8 and duplicates == 0
    assert lake.finance() == {"captured_cents": 4000, "refunded_cents": 1000, "net_cash_cents": 3000}
    assert [r["region"] for r in lake.history(1)] == ["CA", "NY"]
    assert [r["is_current"] for r in lake.history(1)] == [0, 1]
    assert lake.history(2)[-1]["is_deleted"] == 1
    assert len(lake.rows("customers")) == 1
    lake.check_invariants()


def test_replayed_events_are_idempotent(lake):
    changes = scenario()
    lake.ingest(changes)
    inserted, duplicates = lake.ingest(changes)
    assert inserted == 0
    assert duplicates == len(changes)
    assert lake.conn.execute("SELECT COUNT(*) FROM event_log").fetchone()[0] == len(changes)
    assert len(lake.history(1)) == 2


def test_out_of_order_delivery_preserves_latest_offset(lake):
    first = normalize_event("commerce.commerce.customers", 0, 10, {"id": 1, "name": "new", "region": "ON"})
    stale = normalize_event("commerce.commerce.customers", 0, 2, {"id": 1, "name": "old", "region": "BC"})
    lake.ingest([first, stale])
    assert lake.rows("customers")[0]["name"] == "new"
    assert [v["name"] for v in lake.history(1)] == ["old", "new"]


def test_delete_reinsert(lake):
    topic = "commerce.commerce.customers"
    events = [
        normalize_event(topic, 0, 0, {"id": 1, "name": "original", "region": "CA", "__op": "c"}),
        normalize_event(topic, 0, 1, {"id": 1, "name": "original", "__op": "d", "__deleted": "true"}),
        normalize_event(topic, 0, 2, {"id": 1, "name": "recreated", "region": "NY", "__op": "c"}),
    ]
    lake.ingest(events)
    assert lake.rows("customers")[0]["name"] == "recreated"
    assert [r["is_deleted"] for r in lake.history(1)] == [0, 1, 0]
    lake.check_invariants()


def test_reject_entity_cross_partition(lake):
    topic = "commerce.commerce.customers"
    lake.ingest([normalize_event(topic, 0, 0, {"id": 1, "name": "x"})])
    with pytest.raises(ValueError, match="partition"):
        lake.ingest([normalize_event(topic, 1, 1, {"id": 1, "name": "y"})])


def test_reference_persists_to_file(tmp_path: Path):
    db_path = tmp_path / "lake.db"
    lake = ReferenceLakehouse(db_path)
    lake.ingest(scenario())
    lake.close()
    reloaded = ReferenceLakehouse(db_path)
    assert reloaded.finance()["net_cash_cents"] == 3000
    reloaded.check_invariants()
    reloaded.close()


def test_failed_event_does_not_partially_commit(lake):
    topic = "commerce.commerce.customers"
    first = normalize_event(topic, 0, 0, {"id": 1, "name": "a"})
    second = normalize_event(topic, 1, 1, {"id": 1, "name": "b"})
    with pytest.raises(ValueError):
        lake.ingest([first, second])
    assert lake.conn.execute("SELECT COUNT(*) FROM event_log").fetchone()[0] == 0


def test_pending_and_failed_transactions_excluded(lake):
    topic = "commerce.commerce.payments"
    events = [
        normalize_event(topic, 0, 0, {"id": 1, "amount_cents": 1000, "status": "captured"}),
        normalize_event(topic, 0, 1, {"id": 2, "amount_cents": 500, "status": "pending"}),
        normalize_event(topic, 0, 2, {"id": 3, "amount_cents": 900, "status": "failed"}),
    ]
    lake.ingest(events)
    assert lake.finance()["captured_cents"] == 1000


def test_update_can_change_payment_status(lake):
    topic = "commerce.commerce.payments"
    lake.ingest([normalize_event(topic, 0, 0, {"id": 1, "amount_cents": 800, "status": "pending"})])
    assert lake.finance()["captured_cents"] == 0
    lake.ingest([normalize_event(topic, 0, 1, {"id": 1, "amount_cents": 800, "status": "captured"})])
    assert lake.finance()["captured_cents"] == 800


def test_delete_removes_payment_from_cash(lake):
    topic = "commerce.commerce.payments"
    lake.ingest([normalize_event(topic, 0, 0, {"id": 1, "amount_cents": 800, "status": "captured"})])
    lake.ingest([normalize_event(topic, 0, 1, {"id": 1, "__deleted": "true", "__op": "d"})])
    assert lake.finance()["captured_cents"] == 0
