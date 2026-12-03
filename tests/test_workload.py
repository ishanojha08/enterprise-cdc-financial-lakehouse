"""Test deterministic workloads without Docker and validate edge contracts."""
import pytest
from cdc_lakehouse.workload import (
    WorkloadConfig, ranges, customer_sql, bootstrap_sql, mutation_sql, evolve_sql,
    source_validation_sql,
)


def test_default_target_exceeds_ten_million_changes():
    w = WorkloadConfig()
    assert w.bootstrap_events == 10_010_000
    assert w.expected_mutation_events == 1_101_000
    assert w.bootstrap_events + w.expected_mutation_events > 11_000_000


def test_chunked_ranges_cover_every_row_without_overlap():
    spans = list(ranges(103, 12))
    assert spans[0] == (1, 12) and spans[-1] == (97, 103)
    assert [i for a, b in spans for i in range(a, b+1)] == list(range(1, 104))


def test_bootstrap_source_has_payment_and_order_records():
    q = bootstrap_sql(1, 50, 12)
    assert 'commerce.orders' in q and 'commerce.payments' in q
    assert 'ON CONFLICT (id) DO NOTHING' in q
    assert 'generate_series(1,50)' in q
    assert 'random()' not in q
    assert 'n%12' in q


def test_mutations_are_repeatable_and_include_refunds():
    q = mutation_sql(1, 100)
    assert "p.status='pending'" in q and "o.status='placed'" in q
    assert 'commerce.refunds' in q and 'ON CONFLICT (id) DO NOTHING' in q
    assert 'n%50=0' in q


def test_additive_schema_evolution():
    q = evolve_sql(5000)
    assert 'ADD COLUMN IF NOT EXISTS loyalty_tier' in q
    assert 'IS DISTINCT FROM' in q
    assert 'id < 2000' in q


def test_source_financial_query_independent_of_sink():
    q = source_validation_sql(25, 12)
    assert 'commerce.payments' in q and 'commerce.refunds' in q
    assert 'source_cash_cents' in q


@pytest.mark.parametrize('bad', [0, -1, 50_000_001])
def test_invalid_order_counts_rejected(bad):
    with pytest.raises(ValueError):
        WorkloadConfig(orders=bad)


def test_customer_data_is_synthetic():
    q = customer_sql(100)
    assert '@example.test' in q
