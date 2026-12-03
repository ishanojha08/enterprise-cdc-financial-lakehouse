#!/usr/bin/env python3
"""Strict end-to-end benchmark runner for Docker-capable workstation.

This script *will not* report success without real Kafka->Spark->Iceberg runs,
source-to-target reconciliation and full-refresh equality. Run on a 16+ GB
machine. The authoring environment has no Docker and cannot run this here.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

ROOT=Path(__file__).resolve().parents[1]
ART=ROOT/'artifacts'


def cmd(*args: str, allow_failure: bool=False) -> tuple[float,int]:
    print('RUN', ' '.join(args), flush=True)
    start=time.perf_counter()
    proc=subprocess.run(args,cwd=ROOT,check=False)
    duration=time.perf_counter()-start
    if proc.returncode and not allow_failure:
        raise RuntimeError(f'Command failed (code {proc.returncode}): {args}')
    return duration,proc.returncode


def read_json(name: str) -> dict:
    return json.loads((ART/name).read_text())


def ingested_metrics_since(start_size: int) -> dict:
    path=ART/'integration_ingest_metrics.jsonl'
    if not path.exists():
        raise RuntimeError('Missing Spark microbatch metrics')
    with path.open('rb') as stream:
        stream.seek(start_size)
        records=[json.loads(line) for line in stream if line.strip()]
    if not records:
        raise RuntimeError('No Kafka microbatch records; refusing to report throughput')
    return {
        'microbatch_count':len(records),
        'microbatch_events_sum':sum(int(x['events']) for x in records),
        'incremental_silver_seconds_sum':round(sum(float(x['silver_incremental_seconds']) for x in records),3),
        'microbatch_processing_seconds_sum':round(sum(float(x['processing_seconds']) for x in records),3),
    }


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--orders',type=int,default=1000)
    p.add_argument('--batch-size',type=int,default=500)
    p.add_argument('--customers',type=int,default=100)
    p.add_argument('--fault-test',action='store_true',help='Fail one Spark microbatch after bronze commit')
    p.add_argument('--report',default='artifacts/distributed_verification.json')
    p.add_argument('--allow-existing-state',action='store_true',
        help='Development only: run against prior Compose volumes; cannot support clean benchmark claim')
    a=p.parse_args()
    # Remove stale success evidence *before* doing any new work. A failed or
    # interrupted benchmark must never leave a prior success at this path.
    output_path=ROOT/a.report
    output_path.parent.mkdir(parents=True,exist_ok=True)
    output_path.unlink(missing_ok=True)
    if not shutil.which('docker'):
        p.error('Docker is not installed; distributed claims cannot be verified here.')
    if not shutil.which('make'):
        p.error('GNU Make required')
    if not 1<=a.orders<=50_000_000:
        p.error('invalid orders')
    # A strict benchmark must start with unmodified PostgreSQL/WAL, Kafka, and
    # Iceberg volumes. Do NOT silently delete Docker data. Report the existing
    # volumes and instruct the user to explicitly run `make reset` if needed.
    volume_check=subprocess.run(
        ['docker','volume','ls','--filter',
         'label=com.docker.compose.project=enterprise-cdc-lakehouse',
         '--format','{{.Name}}'], capture_output=True,text=True,check=True)
    existing_volumes=[v.strip() for v in volume_check.stdout.splitlines() if v.strip()]
    if existing_volumes and not a.allow_existing_state:
        raise RuntimeError('Existing project Docker volumes would contaminate the benchmark: '
            + ', '.join(existing_volumes) + '. Run `make reset` ONLY if you are willing '
            'to delete this project’s local Docker data, then rerun.')
    clean_start_verified=not existing_volumes
    start=time.perf_counter()
    phase_times={}
    cmd('docker','compose','config','-q')
    cmd('make','up')
    cmd('make','register')
    # The source and consumer must be quiescent before the Spark catch-up runs.
    phase_times['bootstrap_postgres_seconds'],_=cmd(sys.executable,'scripts/generate_postgres_workload.py',
                  '--orders',str(a.orders),'--batch-size',str(a.batch_size),
                  '--customers',str(a.customers),'--phase','bootstrap')
    cmd(sys.executable,'scripts/wait_replication.py')
    metric_path=ART/'integration_ingest_metrics.jsonl'
    bootstrap_start_offset=metric_path.stat().st_size if metric_path.exists() else 0
    if a.orders >= 100_000:
        # Fewer larger Iceberg MERGEs at scale; trade throughput for memory.
        os.environ.setdefault('MAX_OFFSETS_PER_TRIGGER', '500000')
    if a.fault_test:
        cmd('make','inject-failure')
        print('RUN make ingest (expected injected failure)', flush=True)
        failure = subprocess.run(['make','ingest'],cwd=ROOT,check=False,
                                 capture_output=True,text=True)
        if failure.returncode == 0 or 'INJECTED_FAILURE_AFTER_BRONZE_COMMIT' not in (
                failure.stdout + failure.stderr):
            print((failure.stdout + failure.stderr)[-5000:],flush=True)
            raise AssertionError('The intended after-bronze injected failure was not observed')
        print('Injected failure observed; replaying from uncommitted checkpoint',flush=True)
    phase_times['bootstrap_ingest_seconds'],_=cmd('make','ingest')
    bootstrap_metrics=ingested_metrics_since(bootstrap_start_offset)
    if bootstrap_metrics['microbatch_events_sum']<2*a.orders+a.customers:
        raise AssertionError('Current run did not process the requested bootstrap changes. '
                             'Use a clean Docker state before benchmarking.')
    cmd('make','models')
    cmd('make','validate')
    cmd('make','stats')
    bootstrap_stats=read_json('integration_stats.json')
    expected_min=2*a.orders+a.customers
    if bootstrap_stats['bronze_cdc_events']<expected_min:
        raise AssertionError(f'Only {bootstrap_stats["bronze_cdc_events"]} CDC events; expected >= {expected_min}')
    prior_bytes=metric_path.stat().st_size if metric_path.exists() else 0
    phase_times['mutations_postgres_seconds'],_=cmd(sys.executable,'scripts/generate_postgres_workload.py',
                  '--orders',str(a.orders),'--batch-size',str(a.batch_size),
                  '--customers',str(a.customers),'--phase','mutations')
    cmd(sys.executable,'scripts/wait_replication.py')
    phase_times['incremental_ingest_seconds'],_=cmd('make','ingest')
    silver_metrics=ingested_metrics_since(prior_bytes)
    cmd('make','models')
    cmd('make','validate')
    cmd('make','stats')
    incremental_stats=read_json('integration_stats.json')
    incremental_finance=read_json('integration_validation.json')
    if not incremental_finance['passed']:
        raise AssertionError('Source-to-Iceberg reconciliation failed')
    if incremental_stats['bronze_cdc_events']<expected_min:
        raise AssertionError('Source events missing after incremental catch-up')
    if incremental_stats['gold_scd2_customer_versions'] < a.customers:
        raise AssertionError('SCD Type 2 history contains fewer versions than the customers inserted')
    if 'loyalty_tier' not in incremental_stats['silver_customer_columns']:
        raise AssertionError('Additive source-to-Iceberg customer schema evolution did not occur')
    if incremental_stats['silver_orders']<a.orders or incremental_stats['silver_payments']<a.orders:
        raise AssertionError('Silver latest-state order/payment counts below requested workload')
    phase_times['full_refresh_seconds_including_startup'],_=cmd('make','full-refresh')
    cmd('make','models')
    cmd('make','validate')
    cmd('make','stats')
    full_stats=read_json('integration_stats.json')
    full_finance=read_json('integration_validation.json')
    if incremental_stats!=full_stats:
        # Exclude generated timestamp while requiring identical row counts/cents.
        x={k:v for k,v in incremental_stats.items() if k!='timestamp_utc'}
        y={k:v for k,v in full_stats.items() if k!='timestamp_utc'}
        if x!=y:
            raise AssertionError(f'Incremental and full refresh states differ: {x} vs {y}')
    if incremental_finance['gold_net_cash_cents']!=full_finance['gold_net_cash_cents']:
        raise AssertionError('Incremental and full refresh cash totals disagree')
    baseline=read_json('full_refresh_metrics.json')
    inc_seconds=silver_metrics['incremental_silver_seconds_sum']
    full_seconds=float(baseline['seconds'])
    report={
        'verification_timestamp_utc':datetime.now(timezone.utc).isoformat(),
        'actual_distributed_pipeline_executed':True,
        'success':True,
        'environment':'Docker Compose local lab, not a production cluster',
        'warehouse':os.environ.get('S3_WAREHOUSE','s3://warehouse/'),
        'object_store_endpoint':os.environ.get('S3_ENDPOINT','http://rustfs:9000'),
        'storage_backend':'AWS S3' if (
            os.environ.get('S3_ENDPOINT','').startswith('https://s3.')
            and os.environ.get('S3_WAREHOUSE','') not in ('','s3://warehouse/'))
            else 'S3-compatible local object store',
        'spark_max_offsets_per_trigger':os.environ.get('MAX_OFFSETS_PER_TRIGGER','100000'),
        'postgres_orders_requested':a.orders,
        'synthetic_source_cdc_events_verified':incremental_stats['bronze_cdc_events'],
        'bootstrap_silver':bootstrap_stats,
        'post_incremental_silver':incremental_stats,
        'post_full_refresh_silver':full_stats,
        'financial_reconciliation':incremental_finance,
        'bootstrap_microbatch_metrics':bootstrap_metrics,
        'bootstrap_effective_kafka_to_iceberg_events_per_sec':round(
            bootstrap_metrics['microbatch_events_sum']/phase_times['bootstrap_ingest_seconds'],2),
        'microbatch_metrics':silver_metrics,
        'benchmark_caveat':'Silver incremental MERGE over new Kafka changes vs complete Silver rebuild from all Bronze history; not a whole-pipeline wall-clock comparison',
        'incremental_silver_seconds':inc_seconds,
        'full_refresh_silver_seconds':full_seconds,
        'incremental_faster_percent':round(100*(1-inc_seconds/full_seconds),2) if full_seconds else None,
        'phase_wall_times':phase_times,
        'total_seconds':round(time.perf_counter()-start,3),
        'fault_injection_tested':a.fault_test,
        'clean_start_verified':clean_start_verified,
    }
    report_path=output_path
    report_path.parent.mkdir(parents=True,exist_ok=True)
    report_path.write_text(json.dumps(report,indent=2)+'\n')
    print(json.dumps(report,indent=2))


if __name__=='__main__':main()
