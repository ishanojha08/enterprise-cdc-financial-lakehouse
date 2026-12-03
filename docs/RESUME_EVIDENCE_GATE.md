# Flagship resume claim acceptance gates

The desired bullets are **goals**, not claims currently earned:

> Architected PostgreSQL-to-Iceberg CDC pipelines using Debezium, Kafka,
> PySpark, and AWS S3, processing 10M+ synthetic change events with incremental
> MERGE operations, schema evolution, and SCD Type 2 history.
>
> Engineered idempotent processing, automated financial reconciliation, and
> fault-tolerant recovery; benchmarked [X] events/sec with [Y]% faster
> incremental processing versus full refreshes.

Run:

```bash
python scripts/assess_resume_claims.py --report artifacts/distributed_verification.json --strict
```

A **strict pass** requires every condition, including a clean Docker benchmark state:

| Condition | Required proof |
|---|---|
| True distributed execution | Actual PostgreSQL + Debezium + broker + Spark + Iceberg run |
| At least 10M events | Unique bronze CDC event count from the distributed run |
| AWS S3 | Actual integrated AWS S3 warehouse, not local RustFS |
| Incremental MERGE | Spark Silver update logic executed |
| Additive evolution | `loyalty_tier` appeared in Iceberg Silver after source ALTER |
| SCD2 | Gold customer history includes updates (more versions than current customers) |
| Financial controls | Independent source-vs-Iceberg cash **and per-table aggregate** metrics match |
| Recovery | Spark microbatch failed after Bronze commit and later converged |
| [X] rate | Verified distributed Kafka-to-Iceberg events per wall-clock second |
| [Y]% improvement | Incremental Silver MERGE benchmark is truly faster than full Silver rebuild |

The `strict` flag exits nonzero unless all conditions are satisfied. Local
SQLite values are not accepted as evidence of Kafka/Spark throughput. The
one-run [Y] metric is experimental; for a public resume, repeat benchmark runs
and report median values rather than choosing the fastest run.

A failed check is an engineering task, **not** permission to edit the JSON.

**Current status:** A real 11.1M-event SQLite reference benchmark passes, with
source-to-target arithmetic equality and event-deduplication checks. No
actual distributed, recovery or AWS S3 run has yet passed in this environment.
