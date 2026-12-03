# Validation evidence and full-system checklist

## Verified in the authoring environment

- Python 3.13 syntax compilation of the pure-Python package and Spark job.
- `pytest` suite (59 passing tests): parser envelope/flattening/deletion behavior, invalid inputs,
  idempotent replays, late-event ordering, entity partition invariants,
  persistent database reopen, atomic failure rollback, SCD2 history,
  monetary reconciliation, payment status changes and delete handling.
- Five deterministic adversarial tests with shuffled CDC event delivery, replay,
  updates/deletes and independent cash-total expectations. See `tests/test_replay_stress.py`.
- `PYTHONPATH=src python -m cdc_lakehouse demo`: synthetic scenario converges
  to 3,000 cents net collected and detects eight duplicate replays.
- An actual 5M-order local SQLite reference scale test processed 11.1M distinct
  events, including 1M updates and 100k refunds, in approximately 24.23
  seconds. Both incremental and full-rebuild gold models exactly reconciled
  against independent source cash totals; measured incremental 0.768s versus
  full refresh 2.042s (62.4% faster). **Not** distributed throughput.
- Deterministic PostgreSQL SQL source-change generation for >10M events has
  passed local syntax/structure checks, but it has not been executed in Postgres.

## Not yet verified here

- Docker images pull successfully and interoperate on a target workstation.
- Debezium initial snapshot / Postgres replication slot.
- Kafka-to-Spark Structured Streaming ingestion to the actual Iceberg REST
  catalog and RustFS object store.
- The full source-to-Iceberg financial validator in the distributed stack.
- Worker interruption / recovery in the distributed integration.
- Any distributed-throughput, p95 latency or resource-usage performance claim.

**Do not claim the full path has passed until the checklist below is actually run.**

## Strict integrated runner

On a 16+ GiB Docker host, start with
`python scripts/run_distributed_verification.py --orders 1000 --batch-size 500 --customers 100 --fault-test`.
Only after this passes, run the 5M-order workflow documented in
[`SCALE_AND_AWS.md`](SCALE_AND_AWS.md). Its output is a separate verified
Docker/Spark performance artifact, not the local SQLite reference artifact.

## Integration runbook

1. `docker compose config` — validate the resolved Compose configuration.
2. `make up`, then `docker compose ps`; confirm Postgres, Redpanda, Connect,
   RustFS, Iceberg REST, and Redpanda Console can start.
3. `make register`, `make status` — verify connector **and task** are RUNNING.
4. In Redpanda Console, confirm all four CDC topics and initial snapshot data.
5. `make ingest` — verify bronze and all silver tables contain expected rows.
6. `make models`; `make validate` — source and Iceberg amounts must agree.
7. `make mutate`, rerun ingest/models/validate. Expect source captured=13,200,
   refunds=1,500, net=11,700 cents on clean state.
8. `make inspect` — customer 1 should have at least two SCD2 versions, with
   region CA then WA; loyalty_tier should become gold after migration.
9. Run `make ingest` again **without source changes**, then inspect row counts:
   bronze and silver latest-state counts must remain unchanged.
10. Stop the Spark process between batches or intentionally fail a batch,
    restart, and verify that retry produces neither duplicate bronze offsets
    nor incorrect silver current state. Record exactly where the failure
    occurred; the code does not offer a multi-table atomic commit guarantee.
11. Run `bash scripts/benchmark_run.sh 5000`, record machine CPU/RAM, wall time,
    row counts, validation evidence and Docker image versions. See BENCHMARKS.
12. Run security review and resource cleanup (`make down`).

## Acceptance evidence to publish

- Screenshot of topic contents and connector RUNNING state.
- A successful integration validation JSON from `artifacts/integration_validation.json`.
- Before/after customer SCD2 history and payment/refund aggregate query output.
- Repeat-run idempotency comparison (same row counts and financial totals).
- A reproducible benchmark record that distinguishes ingest runtime from
  total orchestration time and includes hardware configuration.

## Known potential integration adjustments

The Spark/Iceberg/REST/S3-compatible image combinations are version-sensitive.
If catalog authentication, Maven JAR resolution or S3 addressing causes an
integration failure, pin a known-compatible set of versions and record the
change as an architecture decision. Do not silently disable validation to get
a green result. For failures, see RUNBOOK.md.

## Hosted GitHub Actions integration smoke (new)

The manual [`Docker integration smoke` GitHub Actions workflow](../.github/workflows/docker-integration-smoke.yml)
uses a fresh hosted Linux runner for a **real** (small) PostgreSQL → Debezium →
Redpanda → Spark → Iceberg integration run, complete with one simulated
post-bronze failure, source/sink aggregate checks, and incremental/full-refresh
reconciliation. It does **not** claim 10M records, an AWS S3 deployment, or
production uptime. The default hosted runner may be resource-constrained; if
it fails due to capacity or image issues, diagnose the logs and correct the
implementation before making an integration claim.

### What the stricter verifier now requires

- A **clean Docker Compose project**; if prior volumes exist, the runner refuses
  to approve a new benchmark. `make reset` permanently deletes this lab's local
  volumes—use deliberately. `--allow-existing-state` can support development
  troubleshooting but fails the strict resume-evidence gate.
- Source/target aggregate equality for **all four** entities: row counts,
  identifier sums, foreign-key sums, financial amounts, and status-category
  counts. Matching net cash alone is not sufficient.
- A customer Type 2 history with more versions than current customer records,
  observed additive `loyalty_tier` schema evolution, financial reconciliation,
  simulated failure and successful restart, and measured distributed speed.
- Separate AWS S3 evidence if claiming AWS S3 as a verified warehouse. Local
  S3-compatible RustFS does not meet that criterion.
