#!/usr/bin/env python3
"""Best-effort source WAL catch-up gate for quiescent CDC batch experiments."""
from __future__ import annotations
import argparse
import os
import subprocess
import time


def get_lag_bytes() -> int:
    user = os.environ.get('POSTGRES_USER', 'demo')
    db = os.environ.get('POSTGRES_DB', 'commerce')
    sql = """SELECT COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::BIGINT,-1)
FROM pg_replication_slots WHERE slot_name='commerce_cdc_slot';"""
    result = subprocess.run(['docker','compose','exec','-T','postgres','psql','-X','-At',
                             '-U',user,'-d',db,'-c',sql],capture_output=True,text=True,check=True)
    value=result.stdout.strip()
    if not value:
        raise RuntimeError('Debezium replication slot not found')
    return int(value)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--timeout-seconds',type=int,default=3600)
    p.add_argument('--threshold-bytes',type=int,default=1048576)
    p.add_argument('--poll-seconds',type=int,default=5)
    args=p.parse_args()
    until=time.monotonic()+args.timeout_seconds
    ok=0
    while time.monotonic()<until:
        lag=get_lag_bytes()
        print(f'Debezium confirmed WAL lag: {lag:,} bytes',flush=True)
        if 0<=lag<=args.threshold_bytes:
            ok+=1
            if ok>=2:
                print('Source WAL catch-up confirmed (broker still requires sink catch-up).')
                return
        else:
            ok=0
        time.sleep(args.poll_seconds)
    raise SystemExit('WAL catch-up timeout; investigate Debezium/Redpanda. Do not publish throughput.')


if __name__=='__main__':main()
