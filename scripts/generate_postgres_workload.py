#!/usr/bin/env python3
"""Reproducible PostgreSQL change generator through Docker Compose.

Example:
    python scripts/generate_postgres_workload.py --orders 5000000 --phase both
Use --dry-run to verify SQL without a Docker runtime.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from cdc_lakehouse.workload import (  # noqa: E402
    WorkloadConfig, bootstrap_sql, customer_sql, evolve_sql, mutation_sql,
    ranges, source_validation_sql,
)


def invoke_psql(sql: str, dry_run: bool = False) -> str:
    if dry_run:
        return sql[:220].replace('\n', ' ') + (' ...' if len(sql) > 220 else '')
    user = os.environ.get('POSTGRES_USER', 'demo')
    db = os.environ.get('POSTGRES_DB', 'commerce')
    result = subprocess.run(
        ['docker', 'compose', 'exec', '-T', 'postgres', 'psql',
         '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-U', user, '-d', db],
        cwd=ROOT, input=sql, text=True, capture_output=True, check=False,
    )
    if result.returncode:
        raise RuntimeError(f'psql failed: {result.stderr[-3000:]}')
    return result.stdout.strip()


def main() -> None:
    p = argparse.ArgumentParser(description='Generate real PostgreSQL source changes in bounded transactions')
    p.add_argument('--orders', type=int, default=5_000_000)
    p.add_argument('--batch-size', type=int, default=50_000)
    p.add_argument('--customers', type=int, default=10_000)
    p.add_argument('--phase', choices=['bootstrap', 'mutations', 'both'], default='both')
    p.add_argument('--dry-run', action='store_true')
    p.add_argument('--report', default='artifacts/postgres_workload_report.json')
    args = p.parse_args()
    cfg = WorkloadConfig(args.orders, args.batch_size, args.customers)
    if not args.dry_run and shutil.which('docker') is None:
        p.error('Docker CLI is unavailable. Use --dry-run here; run the full test on a Docker host.')
    started = time.perf_counter()
    print(f'Workload: {cfg.orders:,} orders, {cfg.bootstrap_events:,} bootstrap events; '
          f'up to {cfg.expected_mutation_events:,} additional mutation events', flush=True)
    executed = 0
    if args.phase in ('bootstrap', 'both'):
        invoke_psql(customer_sql(cfg.customers), args.dry_run)
        for lo, hi in ranges(cfg.orders, cfg.batch_size):
            invoke_psql(bootstrap_sql(lo, hi, cfg.customers), args.dry_run)
            executed += 1
            if executed % 10 == 0 or hi == cfg.orders:
                print(f'  bootstrap: {hi:,}/{cfg.orders:,} orders inserted (or already present)', flush=True)
    if args.phase in ('mutations', 'both'):
        for lo, hi in ranges(cfg.orders, cfg.batch_size):
            invoke_psql(mutation_sql(lo, hi), args.dry_run)
            executed += 1
            if executed % 10 == 0 or hi == cfg.orders:
                print(f'  mutations: {hi:,}/{cfg.orders:,} order IDs scanned', flush=True)
        invoke_psql(evolve_sql(cfg.customers), args.dry_run)
    source_counts = invoke_psql(source_validation_sql(cfg.orders, cfg.customers), args.dry_run)
    output = {
        'mode': 'SQL generation only (no records processed)' if args.dry_run else 'PostgreSQL source writes',
        'docker_integration_verified': False,  # Integration requires subsequent Spark validation.
        'phase': args.phase,
        'orders_requested': cfg.orders,
        'bootstrap_event_target': cfg.bootstrap_events,
        'mutation_event_target': cfg.expected_mutation_events,
        'transactions_submitted': 0 if args.dry_run else executed,
        'seconds': round(time.perf_counter() - started, 3),
        'source_summary': source_counts,
    }
    target = ROOT / args.report
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(output, indent=2) + '\n')
    print(json.dumps(output, indent=2))


if __name__ == '__main__':
    main()
