"""The distributed source/sink SQL comparison contract is exercised locally."""

import pytest

from cdc_lakehouse.invariants import (
    TABLE_SPEC,
    aggregate_sql,
    compare_aggregates,
    normalized_aggregates,
)


@pytest.mark.parametrize("table", sorted(TABLE_SPEC))
def test_source_and_silver_aggregate_definitions_match(table):
    source = aggregate_sql(table, "source")
    silver = aggregate_sql(table, "silver")
    assert f"FROM commerce.{table}" in source
    assert f"FROM lake.silver.{table} WHERE NOT deleted" in silver
    assert source.replace(f"commerce.{table}", f"lake.silver.{table} WHERE NOT deleted") == silver
    assert "COUNT(*) AS row_count" in source
    assert "SUM(id)" in source


@pytest.mark.parametrize("table", ("orders", "payments", "refunds"))
def test_money_and_statuses_are_verified_not_just_net_cash(table):
    statement = aggregate_sql(table, "silver")
    assert "amount_sum" in statement
    assert "fk_sum" in statement
    for status in TABLE_SPEC[table]["statuses"]:
        assert f"status_{status}" in statement


def test_cash_can_match_while_records_are_missing_and_should_fail():
    source = {"row_count": 3, "id_sum": 100, "amount_sum": 10000}
    sink = {"row_count": 2, "id_sum": 90, "amount_sum": 10000}
    checks = compare_aggregates(source, sink)
    assert checks["amount_sum"]
    assert not all(checks.values())


def test_wrong_status_with_same_amount_should_fail():
    source = {"row_count": 2, "amount_sum": 10000, "status_captured": 2}
    sink = {"row_count": 2, "amount_sum": 10000, "status_captured": 1}
    assert not all(compare_aggregates(source, sink).values())


def test_all_metrics_equal_when_values_are_equivalent():
    assert all(compare_aggregates({"row_count": 3, "id_sum": 600},
                                  {"row_count": 3.0, "id_sum": 600}).values())
    assert normalized_aggregates({"row_count": None}) == {"row_count": 0}


def test_reject_invalid_table_and_side():
    with pytest.raises(ValueError):
        aggregate_sql("payments; DROP TABLE x", "silver")
    with pytest.raises(ValueError):
        aggregate_sql("payments", "untrusted")
    with pytest.raises(ValueError):
        compare_aggregates({"row_count": 1}, {"other": 1})
