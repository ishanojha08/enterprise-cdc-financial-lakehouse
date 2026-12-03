# Project status at delivery

**Project:** Enterprise CDC Lakehouse & Financial Reconciliation

## Implemented in source

- Docker Compose service definitions: PostgreSQL, Kafka-compatible Redpanda,
  Debezium Connect, RustFS object store, Iceberg REST catalog, Spark.
- PostgreSQL relational source with initial synthetic records, update/refund
  and additive-column mutation, larger load generator.
- Debezium connector configuration and registration command.
- Spark Structured Streaming bounded CDC ingest and Iceberg bronze/silver
  incremental MERGE implementations; gold SCD2 and cash models.
- Source-to-target financial validation job.
- Python/SQLite deterministic correctness reference, `cdc-lab` CLI and
  synthetic load benchmark.
- Source constraints and streaming-side required-field checks.
- GitHub Actions reference tests, optional Airflow DAG, optional AWS
  Terraform S3 configuration, documentation and a publishing guide.

## Tests actually executed in this environment

- `pytest`: **59 passing tests** (including schema/workload and 11.1M-scale reference runner tests).
- Python syntax compilation: **passed**.
- Docker Compose YAML parse and repository structural checks: **passed**.
- Local reference CLI demonstration: **passed**, 3,000 cents expected net cash.
- Shell syntax check: **passed**.
- Seeded shuffled-arrival/replay/update/delete/financial correctness matrix: **5/5 passed**.
- Original local reference 20,000-event run completed.
- **Actual SQLite reference scale run:** 11.1M events processed (10M initial,
  1M updates, 100k refunds), deterministic replay check passed, source vs
  analytical cash exactly reconciled, and incremental gold update was 62.4%
  faster than full refresh **in this one local SQLite run only**.
- Workload generator accepts 5M orders and batches PostgreSQL insert/update
  SQL into up to 50k rows/transaction; SQL generation is dry-run validated.
- Distributed acceptance harness includes explicit Kafka/Iceberg count gates,
  recovery injection, data reconciliation and incremental/full-state checks.
- Optional private AWS S3 warehouse configuration added, not deployed.
- Machine-readable report: [`artifacts/HARDENING_VERIFICATION.json`](artifacts/HARDENING_VERIFICATION.json).

## Not executed here

Docker Engine is not available in the authoring environment. The complete
PostgreSQL → Debezium → Redpanda → Spark → Iceberg + RustFS pipeline has
**not** been integration-tested here and may require environment-specific
adjustments to image versions, S3 endpoint integration or JVM dependencies.
Likewise, no distributed-latency, recovery or throughput benchmark is claimed.
The advertised 11.1M event count is **only** for the SQLite reference engine.
A real 10M+ CDC source/processor run still requires a Docker-capable host and
sufficient resources. See `docs/SCALE_AND_AWS.md`.

Before advertising this as a fully deployed or production-reliable platform,
execute `docs/VALIDATION.md` on a machine with Docker and correct any defects.

## Hardening update — 2026-11-28

- **59/59 tests passed** in the authoring environment, including new source-to-
  destination aggregate invariant tests and fail-closed evidence-gate cases.
- Spark validation now independently compares PostgreSQL and Iceberg counts,
  identifier sums, relationship-key sums, amount sums, and status distributions
  for all four entity types. Financial totals alone no longer satisfy the gate.
- The benchmark runner refuses prior Compose volumes by default, prevents a
  failed rerun from retaining stale success evidence, and records whether the
  run used a clean source/stream/warehouse state.
- The Spark submission script now reads a **restricted allowlist** of `.env`
  values without evaluating shell commands, preventing accidental AWS/local
  warehouse misconfiguration.
- A manually triggered GitHub-hosted **real Docker integration smoke** workflow
  was added. It has **not** been executed here; its resource requirements and
  external image compatibility remain to be tested on a GitHub runner.
- The 11.1M-event and 62.4% metrics remain *SQLite reference results only*.
  Kafka/Spark/Iceberg, AWS S3, and distributed throughput are **still unverified**.

See [`docs/HARDENING_REPORT.md`](docs/HARDENING_REPORT.md) for test evidence.
