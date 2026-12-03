"""Portable, independent source-to-lakehouse aggregate correctness contracts.

Source is PostgreSQL commerce.<table>; destination is Iceberg lake.silver.<table>.
These are *different storage engines* queried separately by the Spark integration
job. Aggregate checks catch lost/duplicated entities, missing relationships,
financial drift, and incorrect lifecycle-state transitions. They are not a
cryptographic row-for-row proof, and do not replace representative spot checks.
"""
from __future__ import annotations

from typing import Literal

# Explicit allowlist: do not interpolate untrusted table or column names.
TABLE_SPEC = {
    "customers": {"fk": None, "money": None, "statuses": ()},
    "orders": {
        "fk": "customer_id",
        "money": "total_cents",
        "statuses": ("placed", "fulfilled", "cancelled", "partially_refunded"),
    },
    "payments": {
        "fk": "order_id",
        "money": "amount_cents",
        "statuses": ("pending", "captured", "failed"),
    },
    "refunds": {
        "fk": "order_id",
        "money": "amount_cents",
        "statuses": ("pending", "completed", "failed"),
    },
}


def aggregate_sql(table: str, side: Literal["source", "silver"]) -> str:
    """Generate equivalent aggregate SQL against independent source/target tables.

    Values use integer cents. `deleted` is the soft-deletion flag in Iceberg;
    PostgreSQL represents deletes as physically absent rows. No unbounded
    row materialization is required on the Spark driver, even at 10M+ events.
    """
    if table not in TABLE_SPEC:
        raise ValueError(f"unsupported entity table: {table!r}")
    if side not in ("source", "silver"):
        raise ValueError(f"unsupported side: {side!r}")
    spec = TABLE_SPEC[table]
    select = [
        "COUNT(*) AS row_count",
        "COALESCE(SUM(id),0) AS id_sum",
    ]
    if spec["fk"]:
        select.append(f"COALESCE(SUM({spec['fk']}),0) AS fk_sum")
    if spec["money"]:
        select.append(f"COALESCE(SUM({spec['money']}),0) AS amount_sum")
    for status in spec["statuses"]:
        select.append(f"SUM(CASE WHEN status='{status}' THEN 1 ELSE 0 END) AS status_{status}")
    target = f"commerce.{table}" if side == "source" else f"lake.silver.{table}"
    where = "" if side == "source" else " WHERE NOT deleted"
    return "SELECT " + ", ".join(select) + f" FROM {target}" + where


def normalized_aggregates(row: dict) -> dict[str, int]:
    """Normalize engine-specific decimal/int scalar types without rounding."""
    return {str(key): int(value or 0) for key, value in row.items()}


def compare_aggregates(source: dict, target: dict) -> dict[str, bool]:
    """Check every metric independently so a matching cash total is insufficient."""
    a = normalized_aggregates(source)
    b = normalized_aggregates(target)
    if a.keys() != b.keys():
        raise ValueError(f"metric keys differ: {sorted(a)} != {sorted(b)}")
    return {key: a[key] == b[key] for key in sorted(a)}
