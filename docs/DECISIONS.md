# Architecture Decision Records

## ADR-001 — Change-data capture instead of timestamp-based polling

**Decision:** Debezium reads PostgreSQL WAL and emits explicit row changes.
**Rationale:** Transaction ordering, deletes and initial snapshots are
otherwise difficult to replicate with `updated_at` polling. **Trade-off:**
Requires logical replication privileges, replication-slot management and CDC
connector monitoring.

## ADR-002 — Single partition per source topic

**Decision:** Default one partition per table in this local demonstration.
**Rationale:** Within one partition, offsets can order the changes to a given
entity without cross-partition comparison. **Trade-off:** Limits throughput and
is not an appropriate scaling strategy for huge tables. A scalable version
should route by primary key, persist `(topic,partition,offset)` properly, and
track source transaction positions where applicable.

## ADR-003 — Integer cents for financial calculations

**Decision:** Prices and cash movement use `BIGINT` cents, not IEEE floating
point. **Rationale:** Equality checks for captured and refunded amounts must
not fail because of binary floating-point rounding. **Trade-off:** Supports a
single minor-unit precision; multi-currency and FX would require currency,
scale/precision, conversion timestamps and an explicit accounting model.

## ADR-004 — Apache Iceberg bronze/silver/gold

**Decision:** Use Iceberg via Spark and REST catalog with S3-compatible
storage. **Rationale:** Open table format, snapshot/history support and atomic
per-table commits. **Trade-off:** Requires consistent Spark/Iceberg/S3 JARs and
catalog management; does **not** offer atomic transactions across multiple
tables.

## ADR-005 — Flattened Debezium events

**Decision:** Extract the new record state, preserving delete marker and
operation metadata. **Rationale:** Simplifies SQL parsing and MERGE mapping.
**Trade-off:** Removes before-images and some envelope context. A production
raw layer should retain original event envelopes.

## ADR-006 — Bounded Spark catch-up, optional Airflow

**Decision:** Use `availableNow=True` rather than a permanently running local
stream. **Rationale:** Gives reviewers predictable reproducible snapshots,
allows stopping containers, and makes demonstrations manageable. **Trade-off:**
Not low-latency continuous CDC; source lag is nonzero between runs. The
optional Airflow DAG is an example only, not deployed by default.

## ADR-007 — Maintained S3-compatible RustFS, not retired MinIO images

**Decision:** Use RustFS official image as a local S3-compatible endpoint.
**Rationale:** The former upstream MinIO Docker Hub community images were
withdrawn in 2026; depending on them would make the quickstart unreliable.
**Trade-off:** S3 compatibility should be verified with the exact Iceberg
catalog combination before claiming full-system reproducibility.
