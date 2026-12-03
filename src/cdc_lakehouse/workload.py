"""Deterministic, bounded PostgreSQL CDC workload generation.

Each bootstrap order produces two *real* database inserts when executed through
psql: one order, one payment. Mutations create updates and refunds afterward.
The generator itself does not claim those changes were captured by Debezium.
"""
from __future__ import annotations

from dataclasses import dataclass

ORDER_BASE = 100_000_000
PAYMENT_BASE = 200_000_000
REFUND_BASE = 300_000_000
CUSTOMER_BASE = 1000


@dataclass(frozen=True)
class WorkloadConfig:
    orders: int = 5_000_000
    batch_size: int = 50_000
    customers: int = 10_000

    def __post_init__(self) -> None:
        if not 1 <= self.orders <= 50_000_000:
            raise ValueError("orders must be between 1 and 50,000,000")
        if not 1 <= self.batch_size <= 200_000:
            raise ValueError("batch_size must be between 1 and 200,000")
        if not 1 <= self.customers <= 500_000:
            raise ValueError("customers must be between 1 and 500,000")

    @property
    def bootstrap_events(self) -> int:
        return 2 * self.orders + self.customers

    @property
    def expected_mutation_events(self) -> int:
        # Every tenth initially pending payment is captured and order fulfilled;
        # every fiftieth captured order is half-refunded; plus customer updates.
        return (self.orders // 10) * 2 + self.orders // 50 + min(self.customers, 1000)


def ranges(total: int, batch_size: int):
    if total < 0 or batch_size < 1:
        raise ValueError("invalid batch limits")
    for lo in range(1, total + 1, batch_size):
        yield lo, min(total, lo + batch_size - 1)


def customer_sql(count: int) -> str:
    if not 1 <= count <= 500_000:
        raise ValueError("invalid customers")
    return f"""BEGIN;
INSERT INTO commerce.customers(id,name,region,email)
SELECT {CUSTOMER_BASE}+n, 'Synthetic customer '||n,
CASE n%5 WHEN 0 THEN 'CA' WHEN 1 THEN 'AZ' WHEN 2 THEN 'NY'
WHEN 3 THEN 'TX' ELSE 'WA' END,
'customer'||n||'@example.test'
FROM generate_series(0,{count-1}) AS n
ON CONFLICT (id) DO NOTHING;
COMMIT;
"""


def bootstrap_sql(lo: int, hi: int, customers: int) -> str:
    if not 1 <= lo <= hi <= 50_000_000 or customers < 1:
        raise ValueError("invalid bootstrap range")
    # No random() calls: identical source IDs, amounts and status on every run.
    # All synthetic email addresses use the reserved .test TLD.
    return f"""BEGIN;
INSERT INTO commerce.orders(id,customer_id,status,total_cents)
SELECT {ORDER_BASE}+n, {CUSTOMER_BASE}+(n%{customers}),
CASE WHEN n%10=0 THEN 'placed' ELSE 'fulfilled' END,
990 + ((n::BIGINT*7919) % 45000)
FROM generate_series({lo},{hi}) AS n
ON CONFLICT (id) DO NOTHING;
INSERT INTO commerce.payments(id,order_id,status,amount_cents)
SELECT {PAYMENT_BASE}+n, {ORDER_BASE}+n,
CASE WHEN n%10=0 THEN 'pending' ELSE 'captured' END,
990 + ((n::BIGINT*7919) % 45000)
FROM generate_series({lo},{hi}) AS n
ON CONFLICT (id) DO NOTHING;
COMMIT;
"""


def mutation_sql(lo: int, hi: int) -> str:
    if not 1 <= lo <= hi <= 50_000_000:
        raise ValueError("invalid mutation range")
    # Source IDs map back to original transactions. WHERE clauses avoid emitting
    # no-op UPDATE CDC messages on repeated invocations.
    return f"""BEGIN;
UPDATE commerce.payments p SET status='captured'
FROM generate_series({lo},{hi}) AS n
WHERE n%10=0 AND p.id={PAYMENT_BASE}+n AND p.status='pending';
UPDATE commerce.orders o SET status='fulfilled'
FROM generate_series({lo},{hi}) AS n
WHERE n%10=0 AND o.id={ORDER_BASE}+n AND o.status='placed';
INSERT INTO commerce.refunds(id,order_id,status,amount_cents)
SELECT {REFUND_BASE}+n, {ORDER_BASE}+n, 'completed',
GREATEST(1, (990 + ((n::BIGINT*7919) % 45000))/2)
FROM generate_series({lo},{hi}) AS n
WHERE n%50=0
ON CONFLICT (id) DO NOTHING;
COMMIT;
"""


def evolve_sql(customers: int) -> str:
    if not 1 <= customers <= 500_000:
        raise ValueError("invalid customers")
    count = min(customers, 1000)
    return f"""BEGIN;
ALTER TABLE commerce.customers ADD COLUMN IF NOT EXISTS loyalty_tier TEXT;
UPDATE commerce.customers SET loyalty_tier = CASE WHEN id%3=0 THEN 'gold' ELSE 'standard' END
WHERE id >= {CUSTOMER_BASE} AND id < {CUSTOMER_BASE+count}
AND loyalty_tier IS DISTINCT FROM CASE WHEN id%3=0 THEN 'gold' ELSE 'standard' END;
COMMIT;
"""


def source_validation_sql(orders: int, customers: int) -> str:
    if orders < 1 or customers < 1:
        raise ValueError("invalid totals")
    return f"""SELECT 'source_orders' AS metric,COUNT(*)::TEXT AS value
FROM commerce.orders WHERE id>{ORDER_BASE} AND id<={ORDER_BASE+orders}
UNION ALL
SELECT 'source_payments',COUNT(*)::TEXT FROM commerce.payments
WHERE id>{PAYMENT_BASE} AND id<={PAYMENT_BASE+orders}
UNION ALL
SELECT 'source_refunds',COUNT(*)::TEXT FROM commerce.refunds
WHERE id>{REFUND_BASE} AND id<={REFUND_BASE+orders}
UNION ALL
SELECT 'source_cash_cents',CAST(
(SELECT COALESCE(SUM(amount_cents),0) FROM commerce.payments WHERE status='captured')
-(SELECT COALESCE(SUM(amount_cents),0) FROM commerce.refunds WHERE status='completed') AS TEXT)
ORDER BY metric;
"""
