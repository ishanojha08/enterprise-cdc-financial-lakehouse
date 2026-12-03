"""Reproducible SQLite correctness model (not the Spark/Iceberg production path).

Atomic event log + deterministic current-state rebuild, including delete,
replay, late events and Type-2 customer history. Use this as a test oracle.
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Iterable

from .events import CDCEvent


SCHEMA = """
CREATE TABLE IF NOT EXISTS event_log (
    event_id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    source_offset INTEGER NOT NULL,
    table_name TEXT NOT NULL,
    pk INTEGER NOT NULL,
    op TEXT NOT NULL,
    payload TEXT,
    timestamp_ms INTEGER NOT NULL,
    UNIQUE(topic, partition_id, source_offset)
);
CREATE INDEX IF NOT EXISTS idx_events_entity ON event_log(table_name, pk, source_offset);
CREATE TABLE IF NOT EXISTS current_rows (
    table_name TEXT NOT NULL, pk INTEGER NOT NULL,
    source_offset INTEGER NOT NULL, source_partition INTEGER NOT NULL,
    deleted INTEGER NOT NULL, data_json TEXT,
    PRIMARY KEY(table_name, pk)
);
CREATE TABLE IF NOT EXISTS customer_history (
    customer_id INTEGER NOT NULL, name TEXT, region TEXT,
    valid_from_offset INTEGER NOT NULL, valid_to_offset INTEGER,
    is_current INTEGER NOT NULL, is_deleted INTEGER NOT NULL,
    PRIMARY KEY(customer_id, valid_from_offset)
);
"""


class ReferenceLakehouse:
    def __init__(self, path: str | Path = ":memory:") -> None:
        self.conn = sqlite3.connect(str(path))
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    def close(self) -> None:
        self.conn.close()

    def ingest(self, events: Iterable[CDCEvent | None]) -> tuple[int, int]:
        """Persist new events once, apply newest offset; report inserted/duplicate.

        A one-partition-per-CDC-topic assumption is enforced here to preserve
        per-entity ordering. Production Kafka deployments can instead partition
        by entity ID with the partition included in the entity's version key.
        """
        inserted = duplicates = 0
        with self.conn:
            for event in events:
                if event is None:
                    continue
                prior_partition = self.conn.execute(
                    "SELECT source_partition FROM current_rows WHERE table_name=? AND pk=?",
                    (event.table, event.pk),
                ).fetchone()
                if prior_partition is not None and prior_partition[0] != event.partition:
                    raise ValueError("entity moved between partitions: unsupported ordering")
                cursor = self.conn.execute(
                    """INSERT OR IGNORE INTO event_log
                    (event_id,topic,partition_id,source_offset,table_name,pk,op,payload,timestamp_ms)
                    VALUES(?,?,?,?,?,?,?,?,?)""",
                    (
                        event.event_id, event.topic, event.partition, event.offset,
                        event.table, event.pk, event.operation,
                        json.dumps(event.record, sort_keys=True) if event.record is not None else None,
                        event.timestamp_ms,
                    ),
                )
                if cursor.rowcount == 0:
                    duplicates += 1
                    continue
                inserted += 1
                self.conn.execute(
                    """INSERT INTO current_rows
                    (table_name,pk,source_offset,source_partition,deleted,data_json)
                    VALUES(?,?,?,?,?,?)
                    ON CONFLICT(table_name,pk) DO UPDATE SET
                    source_offset=excluded.source_offset,
                    source_partition=excluded.source_partition,
                    deleted=excluded.deleted,
                    data_json=excluded.data_json
                    WHERE excluded.source_offset > current_rows.source_offset""",
                    (
                        event.table, event.pk, event.offset, event.partition,
                        int(event.operation == "d"),
                        json.dumps(event.record, sort_keys=True) if event.record else None,
                    ),
                )
            self._rebuild_customers()
        return inserted, duplicates

    def _rebuild_customers(self) -> None:
        """Stable SCD2 representation ordered by Kafka source offsets."""
        rows = self.conn.execute(
            """SELECT pk,source_offset,op,payload FROM event_log
            WHERE table_name='customers' ORDER BY pk,source_offset"""
        ).fetchall()
        by_customer: dict[int, list[sqlite3.Row]] = {}
        for row in rows:
            by_customer.setdefault(row["pk"], []).append(row)
        self.conn.execute("DELETE FROM customer_history")
        for customer_id, versions in by_customer.items():
            for index, row in enumerate(versions):
                payload = json.loads(row["payload"]) if row["payload"] else {}
                end = versions[index + 1]["source_offset"] if index + 1 < len(versions) else None
                self.conn.execute(
                    """INSERT INTO customer_history
                    (customer_id,name,region,valid_from_offset,valid_to_offset,is_current,is_deleted)
                    VALUES(?,?,?,?,?,?,?)""",
                    (
                        customer_id, payload.get("name"), payload.get("region"),
                        row["source_offset"], end, int(end is None), int(row["op"] == "d"),
                    ),
                )

    def rows(self, table: str, include_deleted: bool = False) -> list[dict]:
        sql = "SELECT deleted,data_json FROM current_rows WHERE table_name=?"
        if not include_deleted:
            sql += " AND deleted=0"
        result = []
        for row in self.conn.execute(sql, (table,)):
            result.append(json.loads(row["data_json"]) if row["data_json"] else {})
        return result

    def history(self, customer_id: int) -> list[dict]:
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM customer_history WHERE customer_id=? ORDER BY valid_from_offset",
            (customer_id,),
        )]

    def finance(self) -> dict[str, int]:
        """Cash movements, NOT GAAP revenue recognition: captured minus refunded."""
        captured = sum(int(r["amount_cents"]) for r in self.rows("payments") if r.get("status") == "captured")
        refunded = sum(int(r["amount_cents"]) for r in self.rows("refunds") if r.get("status") == "completed")
        if captured < 0 or refunded < 0:
            raise ValueError("negative cash movement")
        return {"captured_cents": captured, "refunded_cents": refunded, "net_cash_cents": captured - refunded}

    def check_invariants(self) -> None:
        duplicates = self.conn.execute(
            """SELECT COUNT(*) FROM (SELECT topic,partition_id,source_offset,
            COUNT(*) n FROM event_log GROUP BY 1,2,3 HAVING n > 1)"""
        ).fetchone()[0]
        if duplicates:
            raise AssertionError("duplicate event offsets")
        for row in self.conn.execute(
            """SELECT customer_id, SUM(is_current) AS current_count
            FROM customer_history GROUP BY customer_id"""
        ):
            if row["current_count"] != 1:
                raise AssertionError(f"invalid SCD2 current row for {row['customer_id']}")
        expected = self.finance()
        if expected["net_cash_cents"] != expected["captured_cents"] - expected["refunded_cents"]:
            raise AssertionError("cash reconciliation failed")
