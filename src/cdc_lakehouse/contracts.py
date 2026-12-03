"""Source event contract checks, independent of any storage runtime."""
from __future__ import annotations

from .events import CDCEvent, InvalidEvent

REQUIRED = {
    "customers": {"id", "name", "region", "email"},
    "orders": {"id", "customer_id", "status", "total_cents"},
    "payments": {"id", "order_id", "status", "amount_cents"},
    "refunds": {"id", "order_id", "status", "amount_cents"},
}
STATUSES = {
    "orders": {"placed", "fulfilled", "cancelled", "partially_refunded"},
    "payments": {"pending", "captured", "failed"},
    "refunds": {"pending", "completed", "failed"},
}


def validate_contract(event: CDCEvent) -> None:
    """Raise on missing required fields, invalid statuses, or negative cents.

    A delete can legitimately have no after-image; its primary key is retained.
    The local demo uses this as an opt-in validator, while Spark has a matching
    streaming-boundary check before silver updates.
    """
    if event.operation == "d":
        return
    record = event.record
    if record is None:
        raise InvalidEvent("non-delete event needs a row image")
    missing = [field for field in REQUIRED[event.table] if record.get(field) is None]
    if missing:
        raise InvalidEvent(f"{event.table} missing required fields: {sorted(missing)}")
    if event.table in STATUSES and record["status"] not in STATUSES[event.table]:
        raise InvalidEvent(f"invalid {event.table} status: {record['status']!r}")
    for cents in ("amount_cents", "total_cents"):
        if cents in record:
            value = record[cents]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise InvalidEvent(f"{cents} must be a nonnegative integer")
