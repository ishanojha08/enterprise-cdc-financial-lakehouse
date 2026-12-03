# Engineering interview walkthrough and recruiter demonstration

## Five-minute demo narrative

1. **Business problem:** A commerce company updates orders and refunds
   continuously. A daily full extract loses useful change history and can
   misreport cash if updates or deletes are mishandled.
2. **Architecture:** Postgres WAL to Debezium; Kafka-compatible durable topics;
   Spark catch-up to Iceberg bronze/silver; gold SCD2 and financial models.
3. **Correctness:** Explain how one-partition offsets, event IDs and silver
   version guards make replays idempotent per entity.
4. **Failure case:** Demonstrate an update and refund, re-ingest, and reconcile
   the same independent source totals against Iceberg.
5. **Limits:** Show known limitations: not continuous, no global multi-table
   atomicity, local credentials, only one Kafka partition per source topic,
   optional infrastructure not deployed.

## Questions you should be able to defend

- Why CDC rather than querying `updated_at` each hour?
- What is the difference between Kafka topic offset and PostgreSQL LSN?
- How do you handle duplicates after microbatch retries?
- Why is an Iceberg MERGE idempotent under the same source offset?
- Why is using offsets for SCD2 intervals not the same as actual effective time?
- What changes if a topic has 16 partitions? What if its keys get repartitioned?
- What information is lost when flattening Debezium event envelopes?
- Why do you use cash movements rather than recognized revenue?
- How do you verify that a processed refund isn't counted twice?
- Can you guarantee exactly-once outcomes across bronze and four silver tables?
  **No.** Describe replay and convergence semantics precisely.
- How do you benchmark ingestion without counting startup and infrastructure
  overhead as pure stream-processing latency?
- What prevents a schema addition from silently corrupting downstream values?

## Honest CV bullet templates (use only after distributed validation)

- Built PostgreSQL CDC pipelines with Debezium, Kafka-compatible streaming,
  Spark, and Apache Iceberg, implementing incremental upserts, soft-delete
  handling and Type-2 customer history.
- Implemented replay-safe source-to-Iceberg reconciliation for captured
  payments and refunds; validated [N] synthetic change events and recorded
  [measured result] in reproducible failure/replay tests.

Do not say "production-deployed", "exactly-once end-to-end", "real-time
millisecond latency", or cite fabricated throughput. Credit code as your
own work only after you understand, run and can maintain it.
