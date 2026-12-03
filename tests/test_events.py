import json

import pytest

from cdc_lakehouse.events import InvalidEvent, normalize_event

TOPIC = "commerce.commerce.customers"


def test_flattened_debezium_insert():
    event = normalize_event(TOPIC, 0, 3, '{"id":1,"name":"Ada","__op":"c"}')
    assert event is not None
    assert event.event_id == f"{TOPIC}:0:3"
    assert event.operation == "c"
    assert event.record == {"id": 1, "name": "Ada"}


def test_flattened_delete_rewrite():
    event = normalize_event(TOPIC, 0, 8, {"id": 1, "__op": "d", "__deleted": "true"})
    assert event.operation == "d"
    assert event.record is None


def test_envelope_insert_and_delete():
    created = normalize_event(TOPIC, 0, 0, {"op": "c", "after": {"id": 9, "name": "A"}})
    deleted = normalize_event(TOPIC, 0, 1, {
        "payload": {"op": "d", "after": None, "before": {"id": 9, "name": "A"}}
    })
    assert created.record["name"] == "A"
    assert deleted.operation == "d"
    assert deleted.pk == 9
    assert deleted.record is None


def test_tombstone_ignored():
    assert normalize_event(TOPIC, 0, 5, None) is None
    assert normalize_event(TOPIC, 0, 5, "null") is None


def test_invalid_json():
    with pytest.raises(InvalidEvent, match="invalid JSON"):
        normalize_event(TOPIC, 0, 0, "not JSON")


def test_unsupported_table():
    with pytest.raises(InvalidEvent, match="unsupported"):
        normalize_event("commerce.commerce.secrets", 0, 0, {"id": 1})


def test_invalid_id():
    with pytest.raises(InvalidEvent, match="id"):
        normalize_event(TOPIC, 0, 0, {"name": "no id"})


def test_invalid_partition():
    with pytest.raises(InvalidEvent, match="negative"):
        normalize_event(TOPIC, -1, 0, {"id": 1})
