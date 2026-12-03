# Operational runbook

## Startup verification

```bash
docker compose config
docker compose ps
docker compose logs --tail=100 connect
docker compose logs --tail=100 iceberg-rest
make status
```

Healthy enough to proceed: Postgres accepts connections, the CDC connector
and its task are RUNNING, source CDC topics have snapshot messages, RustFS
has a `warehouse` bucket, and the Iceberg REST endpoint responds.

## Ingestion fails on missing Kafka topics

A new Debezium connector may not have completed its initial snapshot. Wait for
snapshot completion and check Redpanda Console. Avoid running the consumer
before the topics exist. `startingOffsets=earliest` is only used on the first
query with a new checkpoint.

## Connector fails or stops making progress

- Inspect `make status` JSON and task stack trace.
- Verify `wal_level=logical` and that the replication slot is not blocked.
- Inspect `pg_replication_slots` in Postgres and available disk space.
- Verify topic publication and source-table privileges.
- **Do not delete a replication slot or checkpoint casually**: it can produce
  missing events or replay effects. Reinitializing volumes is for the synthetic
  lab only.

## Iceberg/S3 permissions or metadata failures

- Verify `warehouse` bucket exists through the RustFS Console.
- Check container DNS names `rustfs:9000`, `iceberg-rest:8181`.
- Confirm AWS/S3 credentials and path-style addressing are consistent between
  catalog and Spark configuration.
- Confirm Maven dependencies match Spark 3.5 and Iceberg runtime 1.10.0.
- Look for partial committed Iceberg table operations; retry is safe per-table
  but there is no global multi-table atomic transaction.

## Validation reports mismatched cash totals

1. Stop source mutations; make sure Debezium has caught up.
2. Run `make ingest`, `make models`, and `make validate` again.
3. Inspect source statuses: only captured payments and completed refunds count.
4. Confirm no malformed event or partition-change exception prevented progress.
5. Inspect `artifacts/integration_validation.json` for failing invariants.
6. Do not suppress or override a failed source-to-target reconciliation.

## Deliberate failure exercises

- Stop the `connect` service, update an order in PostgreSQL, restart Connect;
  check WAL catch-up and resulting Iceberg state after ingest.
- Delete a customer in a throwaway copy without dependent orders, then check
  that `silver.customers.deleted=true` and customer SCD2 includes deletion.
- Kill the Spark job mid-batch, rerun from the same checkpoint, and verify
  uniqueness of bronze offsets and no duplicate current-state entities.
- Update a payment from `pending` to `captured` and re-run reconciliation.

Record exact steps and outcomes. These are **suggested exercises, not already
completed test results**.

## Data reset warning

`make reset` permanently deletes the Postgres, Kafka, RustFS and Spark cache
volumes plus local checkpoints. It is only appropriate for reproducible
synthetic-data demonstrations.
