#!/usr/bin/env python3
"""Large, deterministic SQLite *reference* workload (never Spark throughput).

Actually materializes event IDs and source/current rows, then compares
incremental update vs full refresh for the same final source snapshot.
This script proves local SQL scale/correctness only, not Debezium/Kafka/Iceberg.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sqlite3
import time


def price(n: int) -> int:
    return 990 + (n * 7919) % 45000


def batches(total: int, size: int):
    for first in range(1, total + 1, size):
        yield first, min(total, first + size - 1)


def now() -> float:
    return time.perf_counter()


def setup(db: sqlite3.Connection) -> None:
    db.executescript('''
    PRAGMA journal_mode=WAL;
    PRAGMA synchronous=NORMAL;
    CREATE TABLE IF NOT EXISTS events (event_id INTEGER PRIMARY KEY, kind INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS orders (id INTEGER PRIMARY KEY, amount_cents INTEGER NOT NULL,
        fulfilled INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS payments (id INTEGER PRIMARY KEY, amount_cents INTEGER NOT NULL,
        captured INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS refunds (id INTEGER PRIMARY KEY, amount_cents INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS gold (id INTEGER PRIMARY KEY, net_cash_cents INTEGER NOT NULL);
    ''')


def one(conn: sqlite3.Connection, sql: str) -> int:
    return int(conn.execute(sql).fetchone()[0] or 0)


def bootstrap(db: sqlite3.Connection, orders: int, batch_size: int) -> float:
    started = now()
    for lo, hi in batches(orders, batch_size):
        with db:
            db.executemany('INSERT OR IGNORE INTO events VALUES (?,1)',
                           ((2*n-1,) for n in range(lo, hi+1)))
            db.executemany('INSERT OR IGNORE INTO events VALUES (?,2)',
                           ((2*n,) for n in range(lo, hi+1)))
            db.executemany('INSERT OR IGNORE INTO orders VALUES (?,?,?)',
                           ((n,price(n),int(n%10 != 0)) for n in range(lo, hi+1)))
            db.executemany('INSERT OR IGNORE INTO payments VALUES (?,?,?)',
                           ((n,price(n),int(n%10 != 0)) for n in range(lo, hi+1)))
        if hi % max(batch_size*20, 1) == 0 or hi == orders:
            print(f'  reference bootstrap: {hi:,}/{orders:,} orders', flush=True)
    return now()-started


def seed_gold(db: sqlite3.Connection) -> float:
    start = now()
    with db:
        db.execute('INSERT INTO gold SELECT id,amount_cents*captured FROM payments')
    return now()-start


def mutations(db: sqlite3.Connection, orders: int, batch_size: int) -> float:
    start = now()
    for lo, hi in batches(orders, batch_size):
        with db:
            db.executemany('INSERT OR IGNORE INTO events VALUES (?,3)',
                           ((2*orders+n,) for n in range(lo, hi+1) if n%10==0))
            db.executemany('INSERT OR IGNORE INTO events VALUES (?,4)',
                           ((3*orders+n,) for n in range(lo, hi+1) if n%10==0))
            db.executemany('INSERT OR IGNORE INTO events VALUES (?,5)',
                           ((4*orders+n,) for n in range(lo, hi+1) if n%50==0))
            db.execute('UPDATE payments SET captured=1 WHERE id BETWEEN ? AND ? AND id%10=0', (lo,hi))
            db.execute('UPDATE orders SET fulfilled=1 WHERE id BETWEEN ? AND ? AND id%10=0', (lo,hi))
            db.executemany('INSERT OR IGNORE INTO refunds VALUES (?,?)',
                           ((n,max(1,price(n)//2)) for n in range(lo, hi+1) if n%50==0))
    return now()-start


def incremental_gold(db: sqlite3.Connection) -> float:
    # Scope changes to keys modified in the mutation phase. Every refund key is
    # also divisible by ten, so it is covered by the same change-key predicate.
    start = now()
    with db:
        db.execute('''UPDATE gold SET net_cash_cents =
          (SELECT amount_cents*captured FROM payments WHERE payments.id=gold.id)
          -COALESCE((SELECT amount_cents FROM refunds WHERE refunds.id=gold.id),0)
          WHERE id%10=0''')
    return now()-start


def refresh_gold(db: sqlite3.Connection) -> float:
    start = now()
    with db:
        db.execute('DELETE FROM gold')
        db.execute('''INSERT INTO gold SELECT p.id,p.amount_cents*p.captured
          -COALESCE(r.amount_cents,0) FROM payments p LEFT JOIN refunds r ON r.id=p.id''')
    return now()-start


def run(orders: int, batch_size: int, path: str) -> dict:
    if not 1 <= orders <= 50_000_000 or not 1 <= batch_size <= 200_000:
        raise ValueError('invalid count or batch size')
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        raise FileExistsError(f'refusing to overwrite existing benchmark DB {out}')
    db = sqlite3.connect(out)
    try:
        setup(db)
        start = now()
        bootstrap_seconds = bootstrap(db, orders, batch_size)
        pre_events = one(db,'SELECT COUNT(*) FROM events')
        assert pre_events == 2*orders
        seed_gold_seconds = seed_gold(db)
        mutation_seconds = mutations(db, orders, batch_size)
        expected_event_count = 2*orders + 2*(orders//10) + orders//50
        event_count = one(db,'SELECT COUNT(*) FROM events')
        if event_count != expected_event_count:
            raise AssertionError(f'event log count {event_count} != {expected_event_count}')
        inc_seconds = incremental_gold(db)
        net_inc = one(db,'SELECT SUM(net_cash_cents) FROM gold')
        source_cash = one(db,'SELECT SUM(amount_cents*captured) FROM payments') - one(
            db,'SELECT SUM(amount_cents) FROM refunds')
        if net_inc != source_cash:
            raise AssertionError('incremental financial reconciliation failed')
        full_seconds = refresh_gold(db)
        net_full = one(db,'SELECT SUM(net_cash_cents) FROM gold')
        if net_full != net_inc:
            raise AssertionError('incremental and full refresh results disagree')
        # An attempted second insertion of the first event must not duplicate it.
        with db:
            db.execute('INSERT OR IGNORE INTO events VALUES (1,1)')
        replay_ok = one(db,'SELECT COUNT(*) FROM events') == event_count
        if not replay_ok:
            raise AssertionError('event replay duplicated a record')
        total_sec = now()-start
        return {
            'benchmark': 'SQLite reference only; NOT PostgreSQL/Debezium/Kafka/Spark/Iceberg',
            'orders': orders,
            'bootstrap_events_processed': pre_events,
            'total_unique_events_processed': event_count,
            'updates': 2*(orders//10),
            'refund_events': orders//50,
            'bootstrap_seconds': round(bootstrap_seconds,3),
            'bootstrap_event_rate_per_sec': round(pre_events/bootstrap_seconds,2),
            'mutation_seconds': round(mutation_seconds,3),
            'seed_gold_seconds': round(seed_gold_seconds,3),
            'incremental_gold_seconds': round(inc_seconds,3),
            'full_refresh_gold_seconds': round(full_seconds,3),
            'incremental_faster_percent': round(100*(1-inc_seconds/full_seconds),2) if full_seconds else None,
            'source_cash_cents': source_cash,
            'incremental_cash_cents': net_inc,
            'full_refresh_cash_cents': net_full,
            'financial_reconciliation_passed': True,
            'event_deduplication_passed': replay_ok,
            'total_seconds': round(total_sec,3),
            'database_size_bytes': out.stat().st_size,
        }
    finally:
        db.close()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--orders',type=int,default=50000)
    p.add_argument('--batch-size',type=int,default=50000)
    p.add_argument('--db',default='artifacts/sqlite_scale_benchmark.db')
    p.add_argument('--report',default='artifacts/sqlite_scale_benchmark.json')
    args=p.parse_args()
    data=run(args.orders,args.batch_size,args.db)
    path=Path(args.report)
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(data,indent=2)+'\n')
    print(json.dumps(data,indent=2))

if __name__=='__main__':
    main()
