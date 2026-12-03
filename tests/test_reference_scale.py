import importlib.util
from pathlib import Path


def module():
    file = Path(__file__).resolve().parents[1] / 'scripts/reference_scale_benchmark.py'
    spec = importlib.util.spec_from_file_location('reference_scale_benchmark', file)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def test_small_scale_correctness_and_fair_comparison(tmp_path):
    m = module()
    result = m.run(100, 23, str(tmp_path / 'bench.db'))
    assert result['bootstrap_events_processed'] == 200
    assert result['total_unique_events_processed'] == 222
    assert result['financial_reconciliation_passed']
    assert result['event_deduplication_passed']
    assert result['full_refresh_cash_cents'] == result['incremental_cash_cents']
    assert result['source_cash_cents'] == result['incremental_cash_cents']


def test_reject_reuse_of_database(tmp_path):
    m=module()
    path = str(tmp_path / 'bench.db')
    m.run(20,10,path)
    try:
        m.run(20,10,path)
        assert False, 'must not overwrite benchmarks'
    except FileExistsError:
        pass
