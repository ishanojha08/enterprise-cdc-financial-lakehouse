#!/usr/bin/env python3
"""Fail-closed gate for evidence-based resume claims.

Does not generate/approve impressive numbers without integrated evidence.
Use `--strict` in CI or before publishing a finalized bullet.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path


def assess(report: dict) -> dict:
    total = int(report.get('synthetic_source_cdc_events_verified',0))
    matched = bool(report.get('success')) and bool(report.get('actual_distributed_pipeline_executed'))
    finance = bool(report.get('financial_reconciliation',{}).get('passed'))
    stats = report.get('post_incremental_silver',{})
    evolved = 'loyalty_tier' in stats.get('silver_customer_columns',[])
    scd2 = (int(stats.get('gold_scd2_customer_versions',0)) >
            int(stats.get('gold_scd2_current_customers',0)) >= 1)
    aggregate_report = report.get('financial_reconciliation',{}).get('entity_aggregate_reconciliation',{})
    entities = ('customers','orders','payments','refunds')
    all_entities_match = all(
        table in aggregate_report
        and bool(aggregate_report[table].get('metric_checks'))
        and all(aggregate_report[table]['metric_checks'].values())
        for table in entities
    )
    aws = report.get('storage_backend') == 'AWS S3'
    recovery = bool(report.get('fault_injection_tested'))
    rate=float(report.get('bootstrap_effective_kafka_to_iceberg_events_per_sec',0))
    improvement=float(report.get('incremental_faster_percent',0) or 0)
    result={
        'real_distributed_run_passed':matched,
        'clean_benchmark_environment':bool(report.get('clean_start_verified')),
        'more_than_ten_million_events':total>=10_000_000,
        'source_financial_reconciliation_passed':finance,
        'all_source_to_iceberg_entity_aggregates_match':all_entities_match,
        'iceberg_additive_schema_evolution_observed':evolved,
        'scd_type_2_history_verified':scd2,
        'aws_s3_run_verified':aws,
        'fault_injection_and_recovery_verified':recovery,
        'measured_distributed_event_rate':rate>0,
        'incremental_faster_than_full_refresh':improvement>0,
    }
    result['both_target_bullets_fully_supported']=all(result.values())
    result['distributed_events']=total
    result['distributed_events_per_second']=rate
    result['incremental_faster_percent']=improvement
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--report',default='artifacts/distributed_verification.json')
    p.add_argument('--strict',action='store_true')
    args=p.parse_args()
    path=Path(args.report)
    report=json.loads(path.read_text()) if path.exists() else {}
    evaluation=assess(report)
    print(json.dumps(evaluation,indent=2))
    if args.strict and not evaluation['both_target_bullets_fully_supported']:
        p.exit(1,'The target resume claims are NOT fully verified yet.\n')


if __name__=='__main__':main()
