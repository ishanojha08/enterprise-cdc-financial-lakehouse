# Independent verification report

**Scope:** Local validation of the Enterprise CDC Lakehouse repository. The
Docker-based distributed integration is unverified in this environment.

## Executed checks

| Check | Result | Evidence |
|---|---|---|
| Automated reference-engine suite | PASS — 59 tests | `make test`, including 5 randomized-order/replay scenarios with deterministic seeds |
| Repository structure / Compose YAML parsing | PASS | `python scripts/check_repo.py` |
| Python syntax | PASS | `python -m compileall -q src spark_jobs scripts tests airflow` |
| Sample replay and finance reconciliation | PASS | `make demo`: 8 events, 8 duplicate replays, 3,000 cents net cash |
| Local reference 20k-event benchmark | COMPLETED | SQLite single-process reference, **not** distributed throughput |
| Docker/Debezium/Kafka/Spark/Iceberg pipeline | NOT RUN | Docker Engine and sockets are unavailable |
| Distributed restart/failure recovery | NOT RUN | Requires a working Docker integration |
| AWS deployment and cloud CI | NOT RUN | No deployment credentials or infrastructure present |

## Interpretation

These results establish that the **local Python/SQLite correctness oracle**
handles the included scenarios, including duplicate Kafka-offset IDs, shuffled
arrival, customer update/delete history, payment status transitions, and cash
reconciliation. They do **not** establish that the real distributed components
work together. The Spark pipeline is implemented in source but has not been
executed against its runtime dependencies in this environment.

## Claims safe to make after this validation

- Implemented a PostgreSQL→Debezium→Kafka→Spark→Iceberg reference architecture
  with SQL models and source-to-target reconciliation code (**integration unverified**).
- Built and tested a deterministic CDC correctness reference supporting
  updates, deletes, deduplication, event replay, customer Type 2 history and
  captured-payment-minus-refund calculations.
- Verified 59 automated reference-level tests.

## Claims not supported yet

- Fully functioning deployed end-to-end distributed pipeline.
- Distributed fault-tolerant recovery, exactly-once processing or SLA guarantees.
- Spark/Kafka performance results, p95 latency, throughput improvements, or
  faster-than-full-refresh percentage.
- Production-grade security or AWS deployment.

## Next acceptance gate

Run the steps in `docs/VALIDATION.md` on a Docker-enabled machine or
Docker-capable CI runner. Correct real integration defects, capture
`artifacts/integration_validation.json`, repeat replay and mutation tests,
then run properly controlled performance benchmarks.


## Verification update — 2026-11-28 (local environment)

A fresh `python -m pytest -q` run passed **59/59 tests**, with Python syntax
compilation, bash syntax checks, Docker Compose YAML parsing and structural
checks also passing. The authoring host does not have Docker, a PostgreSQL
server, a Redpanda broker, or a functioning distributed Iceberg deployment.

The new `scripts/reference_scale_benchmark.py` executed **11,100,000 unique
synthetic events** against its SQLite current-state reference, starting with
5M order inserts and 5M payment inserts, followed by 1M updates and 100k
refund inserts. It checked a unique-event ledger, explicit replay idempotency,
independent source/sink cash totals, and equal incremental versus full-refresh
results. The machine-readable benchmark is
`artifacts/sqlite_scale_5m_orders.json`.

A single-run SQLite incremental model update took **0.768 seconds** and full
refresh **2.042 seconds**, an observed improvement of **62.4%**. These are
**not** distributed-pipeline results or AWS S3 performance. The actual
PostgreSQL/Debezium/Kafka/Spark/Iceberg end-to-end benchmark is prepared in
`scripts/run_distributed_verification.py` but has not run.

`python scripts/assess_resume_claims.py --strict` correctly fails until that
distributed verification, AWS S3 integration and fault-injection proof pass.
