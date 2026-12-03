# Synthetic commerce data dictionary

All identifiers and financial values are intentionally synthetic.

| Source field | Type | Meaning |
|---|---|---|
| customers.id | BIGINT | Customer primary key |
| customers.name | TEXT | Display name; entirely fictional |
| customers.region | TEXT | Customer region, represented by two-character code |
| customers.email | TEXT | Synthetic `example.test` contact field |
| customers.loyalty_tier | TEXT | Optional additive column in migration scenario |
| orders.id | BIGINT | Order primary key |
| orders.customer_id | BIGINT | Foreign key to customers |
| orders.status | TEXT | `placed`, `fulfilled`, `cancelled`, `partially_refunded` |
| orders.total_cents | BIGINT | Order amount in minor currency units |
| payments.status | TEXT | `pending`, `captured`, `failed` |
| payments.amount_cents | BIGINT | Nonnegative payment amount in cents |
| refunds.status | TEXT | `pending`, `completed`, `failed` |
| refunds.amount_cents | BIGINT | Nonnegative refund amount in cents |

### Net cash formula

```
net_cash_collected_cents =
    sum(payments.amount_cents where status = 'captured')
  - sum(refunds.amount_cents where status = 'completed')
```

No FX conversion, taxes, revenue-recognition policy, settlement accounting,
fees, chargebacks, or partial capture/authorization semantics are modeled.
These omissions are intentional; they are future extensions rather than
claims of a complete commerce accounting platform.
