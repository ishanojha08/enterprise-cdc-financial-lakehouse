from cdc_lakehouse.cli import benchmark, run_demo


def test_local_demo():
    result = run_demo(":memory:")
    assert result["inserted_events"] == 8
    assert result["duplicates_replay"] == 8
    assert result["cash_reconciliation"]["net_cash_cents"] == 3000


def test_benchmark_works():
    result = benchmark(100)
    assert result["events"] == 100
    assert result["net_cash_cents"] == 10000
