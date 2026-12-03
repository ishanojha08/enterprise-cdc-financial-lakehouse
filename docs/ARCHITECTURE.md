# Architecture and data-contract specification

## Bounded CDC catch-up

PostgreSQL is the OLTP system of record. Debezium reads its WAL via `pgoutput`,
emits initial snapshots and then append-only change events to one topic per
table: `commerce.commerce.{customers,orders,payments,refunds}`. A local Redpanda
broker exposes the standard Kafka API. Spark subscribes to the topics and
uses an `availableNow=True` trigger, then exits. This is **not continuously
running**; repeat `make ingest` or schedule via the optional Airflow DAG.

## Layer contracts

| Layer | Iceberg table | Grain | Delete handling |
|---|---|---|---|
| Bronze | `lake.bronze.cdc_events` | one `(topic, partition, offset)` | delete is a retained event |
| Silver | `lake.silver.customers` | one customer ID | `deleted=true` soft tombstone |
| Silver | `lake.silver.orders` | one order ID | `deleted=true` soft tombstone |
| Silver | `lake.silver.payments` | one payment ID | `deleted=true` soft tombstone |
| Silver | `lake.silver.refunds` | one refund ID | `deleted=true` soft tombstone |
| Gold | `lake.gold.dim_customer_scd2` | one customer version/offset | history retains delete version |
| Gold | `lake.gold.order_cash_summary` | one active order | net captured minus refunded |
| Gold | `lake.gold.customer_cash_summary` | one customer | aggregated net cash |

### Source fields

- **customers:** `id`, `name`, `region`, `email`, optional `loyalty_tier`.
- **orders:** `id`, `customer_id`, `status`, `total_cents`.
- **payments:** `id`, `order_id`, `status`, `amount_cents`.
- **refunds:** `id`, `order_id`, `status`, `amount_cents`.

Amounts are `BIGINT` cents to avoid floating-point drift. Valid status enums
are checked at the PostgreSQL source using SQL constraints. All identifiers
are positive integers. A full production implementation would also validate
field-level contracts at the streaming boundary, emit dead-letter records, and
add permissions and schema-registry compatibility gates.

## Critical correctness rules

1. All change events for a given entity must be on **one Kafka partition**.
   For this exercise, each table topic has exactly one partition. Otherwise,
   comparing raw offsets across partitions is invalid.
2. `event_id := topic + ':' + partition + ':' + offset` is a unique CDC event
   identity. An offset is not a globally unique source transaction number.
3. Within a table, a newer Kafka offset supersedes older state for the same ID.
4. On Spark microbatch retry, bronze `MERGE` avoids event duplication and
   silver `MERGE` ignores older/equal offsets. Each Iceberg table's commit is
   atomic, but bronze and silver have no cross-table transaction.
5. Iceberg SCD2 is reconstructed from bronze events ordered by source offset:
   `valid_from_offset`, exclusive `valid_to_offset`, `is_current`, `is_deleted`.
   Offset validity is not a real-world time interval.
6. Gold cash is `SUM(captured payments) - SUM(completed refunds)`. Pending
   payments and pending/failed refunds do not contribute. This describes net
   cash collected, **not recognized revenue**.
7. Source/sink comparisons should run after CDC catches up and source writes
   stop; otherwise normal lag can cause transient differences.

## Schema evolution

The source mutation adds `loyalty_tier` to `commerce.customers`. Spark's
parsing schema recognizes this optional field, but the **initial Iceberg
silver table does not contain it**. When a non-null value first arrives,
the silver MERGE checks the table schema and issues an additive Iceberg
`ALTER TABLE ADD COLUMN loyalty_tier STRING` before merging. This is a
*constrained, explicitly allowlisted additive schema evolution* demonstration,
not arbitrary schema migration or a schema registry. Removing/renaming existing columns or
changing numeric types requires an explicit migration plan and tests.

## Bronze replay trade-off

The bronze layer retains flattened row images and offsets, rather than raw
unflattened Debezium envelopes. This simplifies the reference architecture but
forfeits some source metadata and before-images. A production lakehouse could
store a full immutable envelope in raw bronze and derive flat silver records.

## Alternative approaches evaluated

- Delta Lake instead of Iceberg: viable, but Iceberg's open catalog API makes
  multi-engine access an instructive addition.
- Flink CDC instead of Spark: well suited to low-latency continuously running
  change streams. This lab intentionally studies bounded Spark microbatches.
- Kafka-native Iceberg sink: simpler connectors exist, but a Spark consumer
  exposes explicit upsert, deduplication and validation design decisions.
- CDC sequence number vs Kafka offsets: source LSN + transaction order is more
  portable to repartitioning, but this lab deliberately uses one partition.

## Data stewardship

Use no customer production data, trading information or proprietary datasets.
Do not treat Docker Compose networking as a real security boundary. The use of
simple login credentials is restricted to the isolated lab and localhost ports.
