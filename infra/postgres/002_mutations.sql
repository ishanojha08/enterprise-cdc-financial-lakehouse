-- Safe to run repeatedly: each mutation converges on the same final source state.
BEGIN;
UPDATE commerce.customers SET region='WA' WHERE id=1;
UPDATE commerce.orders SET status='partially_refunded' WHERE id=101;
INSERT INTO commerce.refunds(id,order_id,status,amount_cents)
VALUES (702,101,'completed',1000)
ON CONFLICT(id) DO UPDATE SET amount_cents=excluded.amount_cents,status=excluded.status;
UPDATE commerce.payments SET status='captured' WHERE id=503;
-- An additive source schema change; prepared downstream schema tolerates missing fields.
ALTER TABLE commerce.customers ADD COLUMN IF NOT EXISTS loyalty_tier TEXT DEFAULT 'standard';
UPDATE commerce.customers SET loyalty_tier='gold' WHERE id=1;
COMMIT;
