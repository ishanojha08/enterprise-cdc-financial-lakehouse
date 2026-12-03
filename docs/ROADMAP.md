# Future engineering work (not yet implemented)

The repository provides a functioning local correctness reference and a Docker
integration implementation **pending full-system execution**. The following
would improve it from a portfolio lab toward a professional platform:

## Reliability

- Add reproducible Docker integration tests in a resource-capable CI runner.
- Persist the full Debezium envelope, source LSN and transaction metadata.
- Support key-partitioned topics with source-level version ordering.
- Introduce a schema registry with explicit compatibility policies.
- Add a structured dead-letter queue and controlled reprocessing workflow.
- Add migration gates for incompatible schema changes.
- Move Spark checkpoints to reliable shared storage with recovery testing.

## Operations

- Export Prometheus/OpenTelemetry service and job metrics.
- Implement pipeline SLIs and alerts for lag, failed reconciliation and
  replication-slot WAL growth.
- Add deployment and configuration tests for optional Airflow orchestration.
- Include infrastructure security scanning and dependency vulnerability checks.

## Data modeling and finance

- Expand finance to double-entry postings, multi-currency transactions,
  refund reversals, chargebacks and period-based recognition rules.
- Implement SCD2 validity by source event timestamps or business effective
  times, not Kafka offsets alone.
- Add Iceberg partitioning, compaction and snapshot retention maintenance.
- Execute and repeat the new distributed incremental-silver MERGE versus
  full-bronze Silver rebuild benchmark on identical final source snapshots;
  the comparison harness exists, but a Docker host is still required.

These are deliberately **not** advertised as existing features or resume
achievements.
