# Independent hardening and verification — 2026-11-28

## Scope and evidence classification

The target resume bullets require a **successful, measured real distributed
pipeline run**. Local unit/reference tests are useful but do not prove that
Kafka Connect, Spark, Iceberg, AWS S3, or their recovery semantics interoperate.
This report keeps those claims separate.

| Check | Executed result | Evidence |
|---|---|---|
| Python unit/contract/reference tests | **59 / 59 PASS** | `PYTHONPATH=src python -m pytest -q` |
| Repository YAML structure | **PASS** | `python scripts/check_repo.py` |
| Python compilation | **PASS** | `python -m compileall -q src scripts spark_jobs tests` |
| Bash syntax | **PASS** | `bash -n scripts/spark-submit.sh` |
| Deterministic sample replay | **PASS** | `PYTHONPATH=src python -m cdc_lakehouse demo` |
| PostgreSQL generator SQL dry-run | **PASS (generation only)** | `python scripts/generate_postgres_workload.py --orders 500 --batch-size 100 --customers 50 --dry-run` |
| Local SQLite 11.1M CDC workload | **PASS, from prior actual run** | `artifacts/sqlite_scale_5m_orders.json` |
| Local SQLite incremental vs full | **0.768s vs 2.042s, single run** | Same local benchmark artifact |
| Strict flagship evidence gate | **FAIL AS DESIGNED** | `python scripts/assess_resume_claims.py --strict` |
| Real Docker distributed integration | **NOT EXECUTED HERE** | Docker unavailable |
| Manual hosted GitHub Actions smoke | **PREPARED, NOT EXECUTED** | `.github/workflows/docker-integration-smoke.yml` |
| 10M+ Kafka/Spark/Iceberg run | **NOT EXECUTED** | Requires Docker-capable host |
| Actual AWS S3 warehouse run | **NOT EXECUTED** | Requires AWS account/bucket and permissions |

The local throughput and speedup **must never be reported as distributed or
cloud-system results**.

## Material changes in this hardening round

1. **Independent source-to-target verification.** A matching net-cash total
   can mask missing orders or incorrect statuses. Added `src/cdc_lakehouse/invariants.py`
   to compare PostgreSQL and Iceberg independently: counts, entity-id sums,
   relationship-key sums, amount totals and status distribution for each table.
   The Spark validation report now includes per-metric equality decisions.
2. **More conservative Type 2-history requirements.** The strict gate requires
   more historical versions than current customer rows, rather than treating
   a single current version as proof of SCD Type 2 update history.
3. **Benchmark contamination protection.** The distributed runner rejects
   existing Compose project volumes unless explicitly overridden and removes
   stale benchmark reports before work starts. Development overrides cannot
   earn the strict resume claim.
4. **AWS warehouse configuration consistency.** Spark's Bash launcher now
   safely reads only an allowlist of S3/AWS settings from `.env` rather than
   silently using a different warehouse than Docker Compose.
5. **A practical integration gate.** Added a manually triggered small GitHub
   Actions Docker job that runs an actual connector/broker/Spark/Iceberg data
   path and intentionally interrupts one microbatch. The workflow must still
   be run and diagnosed; its existence is not a verified result.

## Known limitations and next acceptance criteria

- Aggregate equality is stronger than comparing only cash but does not
  mathematically guarantee row-by-row identity. A future level would use
  source/target canonicalized row fingerprints or exact reconciliation on
  sampled partitions, also independently queried.
- The current design relies on one Kafka partition per entity table; it is a
  correctness simplification and a throughput bottleneck, not a scalable
  multi-partition solution. Don't claim arbitrary Kafka partition scale.
- Bronze and each Silver table commit atomically **individually**, not as one
  transaction across all tables. Failure/replay tests must validate eventual
  convergence after the chosen injection point.
- The project intentionally uses a single-node Docker-based Spark runner and
  bounded `availableNow` streams, not a continuously operated Kubernetes
  production cluster.
- Record exactly which runtime images/JARs worked when a Docker test passes.
  If integration fails, fix real compatibility issues rather than weakening
  contract checks.

### How to advance from local tests to earned flagship bullets

1. Publish the ZIP and run **Actions → Docker integration smoke - real CDC path**.
2. Fix any actual image, connector, Spark, SQL, catalog or storage errors until
   the workflow is green and its validation artifact independently reconciles.
3. On a fresh, suitably provisioned Docker host, run a clean 5M-order /
   **10M+ CDC event** test. Record unique Iceberg event count and elapsed time.
4. Repeat benchmarks on fixed hardware and collect an honest median
   incremental/full-refresh comparison; single-run gains are exploratory.
5. Re-run with a private **real AWS S3** warehouse. Do not label the local
   RustFS bucket “AWS S3.” Verify fault recovery, schema evolution, and
   financial/source-to-target correctness on that run.
6. Only then promote measured numbers into the resume bullets. The strict
   assessment script is deliberately designed to reject incomplete evidence.

**Interpretation:** The repository is substantially hardened and locally
correct under the tested reference cases. The exact target bullets are not
fully verified today, and assuming a SQLite pass implies a Kafka/Spark pass
would be an unsound engineering claim.
