-- Source-load generator. From psql: -v rows=5000 -f infra/postgres/003_load_test.sql
-- Benchmark writes are repeatable by ID and use a fixed customer.
\if :{?rows}
\else
\set rows 5000
\endif
BEGIN;
INSERT INTO commerce.orders(id,customer_id,status,total_cents)
SELECT 100000 + n, 1, 'fulfilled', 2500
FROM generate_series(1, :rows) AS n
ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status,total_cents=EXCLUDED.total_cents;
INSERT INTO commerce.payments(id,order_id,status,amount_cents)
SELECT 200000 + n, 100000 + n, 'captured', 2500
FROM generate_series(1, :rows) AS n
ON CONFLICT (id) DO UPDATE SET status=EXCLUDED.status,amount_cents=EXCLUDED.amount_cents;
COMMIT;
