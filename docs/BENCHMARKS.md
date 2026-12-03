# Performance and repeatability

## Never conflate benchmarks

1. `make benchmark` exercises a **single-process Python/SQLite correctness
   oracle** and is only a local reference measurement.
2. `scripts/benchmark_run.sh` measures a **Docker integration wall-clock
   sequence** including data generation, Spark process startup, source CDC
   catch-up, table merges, gold models and reconciliation.
3. A pure streaming throughput experiment requires separate measurement of
   ingress events, consumed offsets, elapsed processing window and latency.
   Such a test has **not been conducted in this repository yet**.

## Baseline methodology for a meaningful published result

| Dimension | What to record |
|---|---|
| Hardware | Processor model, allocated CPU cores, total RAM, OS, disk type |
| Runtime | Docker, Spark, Iceberg, Java, Debezium and broker versions |
| Inputs | Number of inserted/updated/deleted rows, bytes, key distribution |
| Scenario | Cold start vs warm run; number of source-table partitions |
| Metric | Wall time, source event count, effective records/s, CPU/RAM |
| Validation | Source-to-gold reconciliation and duplicate-offset invariants |
| Repetitions | At least 5 independent runs; report median and p95 ranges |
| Disclosure | Synthetic local benchmark; never call it a production SLA |

For incremental versus full refresh comparisons, use the **same source
snapshot** and document both plans, storage footprint, and correctness. Avoid
claiming a percent improvement unless baseline and candidate are equivalent.

## Suggested experiment matrix

- Initial snapshot with 1k, 10k, and 100k source records.
- Continuous updates of 1%, 10%, and 50% of total entities.
- Repeated updates to the same hot key vs uniform key distribution.
- Consumer checkpoint replay after interrupting a microbatch.
- Schema addition (`loyalty_tier`) and a deliberately incompatible schema
  change in a disposable environment.
- Compare a full rebuild against an incremental merge with consistent outputs.

## Result template (fill only after execution)

| Scenario | Events | Median seconds | p95 seconds | Records/s | Correctness |
|---|---:|---:|---:|---:|---|
| Initial snapshot | TBD | TBD | TBD | TBD | TBD |
| Incremental 10% update | TBD | TBD | TBD | TBD | TBD |
| Microbatch replay | TBD | TBD | TBD | TBD | TBD |

### Verified SQLite reference run — not Spark or Kafka

Five million synthetic orders and payments (10,000,000 initial events) plus
1,000,000 order/payment updates and 100,000 refunds were ingested in the local
reference runner on this authoring host. The run recorded:

| Reference measurement | Observed |
|---|---:|
| Distinct event IDs | 11,100,000 |
| Initial event insertion throughput | 587,998.08 events/s |
| Incremental gold update | 0.768 seconds |
| Full-rebuild gold update | 2.042 seconds |
| Incremental improvement | 62.4% |
| Independent source vs target cash totals | Exact match |

**This is not a Kafka throughput number**. It is a single local SQLite benchmark
with no cross-run variability estimates. Re-run and report median values on
comparable hardware before advertising a repeatable performance result.
Machine-readable proof: `artifacts/sqlite_scale_5m_orders.json`.

### Unverified distributed experiment

`python scripts/run_distributed_verification.py --orders 5000000
--batch-size 50000 --customers 10000` is the separate real CDC acceptance
and performance runner. The full Docker/Spark/Iceberg integration has not been
executed in this authoring environment (Docker is unavailable). Its claimed
throughput, incremental percentage and failure-recovery results remain **TBD**.

