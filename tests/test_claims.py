import importlib.util
from pathlib import Path


def module():
    file=Path(__file__).resolve().parents[1]/'scripts/assess_resume_claims.py'
    spec=importlib.util.spec_from_file_location('assess_resume_claims',file)
    m=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_empty_artifacts_never_support_resume_claims():
    result=module().assess({})
    assert not result['both_target_bullets_fully_supported']
    assert all(v is False for k,v in result.items() if k not in
               {'distributed_events','distributed_events_per_second','incremental_faster_percent'})


def test_aws_and_fault_are_required():
    report={'actual_distributed_pipeline_executed':True,'success':True,
            'clean_start_verified':True,
            'synthetic_source_cdc_events_verified':11_100_000,
            'financial_reconciliation':{'passed':True,
                'entity_aggregate_reconciliation':{
                    t:{'metric_checks':{'row_count':True,'id_sum':True}}
                    for t in ('customers','orders','payments','refunds')}},
            'post_incremental_silver':{'silver_customer_columns':['loyalty_tier'],
                                       'gold_scd2_customer_versions':1200,
                                       'gold_scd2_current_customers':1000},
            'bootstrap_effective_kafka_to_iceberg_events_per_sec':1234,
            'incremental_faster_percent':26.3,
            'storage_backend':'S3-compatible local object store',
            'fault_injection_tested':False}
    result=module().assess(report)
    assert not result['both_target_bullets_fully_supported']
    assert result['more_than_ten_million_events']
    assert not result['aws_s3_run_verified']
    assert not result['fault_injection_and_recovery_verified']
    report.update(storage_backend='AWS S3',fault_injection_tested=True)
    assert module().assess(report)['both_target_bullets_fully_supported']


def test_matching_cash_only_is_not_enough_for_claim_gate():
    report={'actual_distributed_pipeline_executed':True,'success':True,
            'clean_start_verified':True,
            'synthetic_source_cdc_events_verified':12_000_000,
            'financial_reconciliation':{'passed':True},
            'post_incremental_silver':{'silver_customer_columns':['loyalty_tier'],
                                       'gold_scd2_customer_versions':1200,
                                       'gold_scd2_current_customers':1000},
            'bootstrap_effective_kafka_to_iceberg_events_per_sec':1234,
            'incremental_faster_percent':26.3,
            'storage_backend':'AWS S3',
            'fault_injection_tested':True}
    result=module().assess(report)
    assert result['source_financial_reconciliation_passed']
    assert not result['all_source_to_iceberg_entity_aggregates_match']
    assert not result['both_target_bullets_fully_supported']


def test_single_failed_entity_invariant_blocks_claims():
    report={'actual_distributed_pipeline_executed':True,'success':True,
            'clean_start_verified':True,
            'synthetic_source_cdc_events_verified':12_000_000,
            'financial_reconciliation':{'passed':True,
              'entity_aggregate_reconciliation':{t:{'metric_checks':{'row_count':True}}
                 for t in ('customers','orders','payments','refunds')}},
            'post_incremental_silver':{'silver_customer_columns':['loyalty_tier'],
                                       'gold_scd2_customer_versions':1200,
                                       'gold_scd2_current_customers':1000},
            'bootstrap_effective_kafka_to_iceberg_events_per_sec':1234,
            'incremental_faster_percent':26.3, 'storage_backend':'AWS S3',
            'fault_injection_tested':True}
    report['financial_reconciliation']['entity_aggregate_reconciliation']['payments']['metric_checks']['row_count']=False
    result=module().assess(report)
    assert not result['all_source_to_iceberg_entity_aggregates_match']
    assert not result['both_target_bullets_fully_supported']


def test_previous_state_invalidates_benchmark_even_with_good_metrics():
    report={'actual_distributed_pipeline_executed':True,'success':True,
            'clean_start_verified':False,
            'synthetic_source_cdc_events_verified':12_000_000,
            'financial_reconciliation':{'passed':True,
              'entity_aggregate_reconciliation':{t:{'metric_checks':{'row_count':True}}
                 for t in ('customers','orders','payments','refunds')}},
            'post_incremental_silver':{'silver_customer_columns':['loyalty_tier'],
                                       'gold_scd2_customer_versions':1200,
                                       'gold_scd2_current_customers':1000},
            'bootstrap_effective_kafka_to_iceberg_events_per_sec':1234,
            'incremental_faster_percent':26.3,
            'storage_backend':'AWS S3','fault_injection_tested':True}
    result=module().assess(report)
    assert result['all_source_to_iceberg_entity_aggregates_match']
    assert not result['clean_benchmark_environment']
    assert not result['both_target_bullets_fully_supported']
