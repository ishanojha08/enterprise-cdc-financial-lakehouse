import pytest

from cdc_lakehouse.contracts import validate_contract
from cdc_lakehouse.events import InvalidEvent, normalize_event


def evt(table, payload, op="u"):
    return normalize_event(
        f"commerce.commerce.{table}", 0, 1, {"__op": op, **payload}
    )


def test_payment_contract_valid():
    validate_contract(evt("payments", {"id": 1, "order_id": 10, "status": "captured", "amount_cents": 0}))


def test_required_fields_enforced():
    with pytest.raises(InvalidEvent, match="required"):
        validate_contract(evt("customers", {"id": 1, "name": "Avery"}))


def test_negative_currency_rejected():
    with pytest.raises(InvalidEvent, match="nonnegative"):
        validate_contract(evt("payments", {"id": 1, "order_id": 10, "status": "captured", "amount_cents": -100}))


def test_invalid_status_rejected():
    with pytest.raises(InvalidEvent, match="invalid"):
        validate_contract(evt("orders", {"id": 1, "customer_id": 1, "status": "lost", "total_cents": 50}))


def test_delete_does_not_require_after_image():
    validate_contract(evt("customers", {"id": 1}, "d"))
