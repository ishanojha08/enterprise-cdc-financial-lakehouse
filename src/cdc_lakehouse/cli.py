"""Local, Docker-free deterministic demonstration and benchmark."""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from .contracts import validate_contract
from .demo import scenario
from .events import normalize_event
from .reference import ReferenceLakehouse


def run_demo(database: str) -> dict:
    lake = ReferenceLakehouse(database)
    try:
        events = scenario()
        for event in events:
            validate_contract(event)
        inserted, duplicates = lake.ingest(events)
        _, replay_duplicates = lake.ingest(events)
        lake.check_invariants()
        return {
            "mode": "local-sqlite-reference (no Kafka/Spark/Iceberg)",
            "inserted_events": inserted,
            "duplicates_first_pass": duplicates,
            "duplicates_replay": replay_duplicates,
            "customer_1_history": lake.history(1),
            "customer_2_deleted": not lake.rows("customers", include_deleted=False) or len(lake.rows("customers")) == 1,
            "cash_reconciliation": lake.finance(),
        }
    finally:
        lake.close()


def benchmark(n: int) -> dict:
    if n < 1:
        raise ValueError("n must be positive")
    lake = ReferenceLakehouse()
    try:
        events = [normalize_event(
            "commerce.commerce.payments", 0, i,
            {"id": i + 1, "order_id": (i // 2) + 1, "status": "captured", "amount_cents": 100},
            i * 1000,
        ) for i in range(n)]
        begin = time.perf_counter()
        inserted, _ = lake.ingest(events)
        elapsed = time.perf_counter() - begin
        lake.check_invariants()
        return {
            "benchmark": "SQLite correctness oracle, not Spark throughput",
            "events": inserted, "elapsed_seconds": round(elapsed, 4),
            "events_per_second": round(inserted / max(elapsed, 1e-9), 2),
            "net_cash_cents": lake.finance()["net_cash_cents"],
        }
    finally:
        lake.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="CDC Lakehouse local correctness reference")
    sub = parser.add_subparsers(dest="command", required=True)
    demo = sub.add_parser("demo")
    demo.add_argument("--db", default=":memory:", help="SQLite output file")
    bench = sub.add_parser("benchmark")
    bench.add_argument("--events", type=int, default=5000)
    args = parser.parse_args()
    if args.command == "demo":
        if args.db != ":memory:":
            Path(args.db).parent.mkdir(parents=True, exist_ok=True)
        print(json.dumps(run_demo(args.db), indent=2))
    elif args.command == "benchmark":
        print(json.dumps(benchmark(args.events), indent=2))


if __name__ == "__main__":
    main()
