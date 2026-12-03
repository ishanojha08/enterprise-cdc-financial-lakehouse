"""PostgreSQL CDC -> Iceberg bronze/silver/gold via Spark 3.5 + Kafka.

Run only inside the provided Docker Compose Spark container using
scripts/spark-submit.sh. This path requires Docker and is NOT exercised by the
Docker-free pytest suite; see docs/VALIDATION.md for the integration checklist.

Operational contract:
* One Kafka partition per Debezium source table, so offsets order each entity.
* At-least-once Spark microbatch delivery, idempotent Iceberg silver MERGE.
* Bronze events unique by topic/partition/offset across replay attempts.
* An interrupted microbatch is retried; never claim atomicity across tables.
"""
from __future__ import annotations

import json
import os
import time
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F, types as T

# Pure-Python source-vs-sink contracts are also unit tested without Spark.
sys.path.insert(0, "/opt/project/src")
from cdc_lakehouse.invariants import (TABLE_SPEC, aggregate_sql, compare_aggregates,
                                      normalized_aggregates)

TABLES = {
    "customers": [
        ("id", "BIGINT"), ("name", "STRING"), ("region", "STRING"),
        ("email", "STRING"),
    ],
    "orders": [
        ("id", "BIGINT"), ("customer_id", "BIGINT"),
        ("status", "STRING"), ("total_cents", "BIGINT"),
    ],
    "payments": [
        ("id", "BIGINT"), ("order_id", "BIGINT"),
        ("status", "STRING"), ("amount_cents", "BIGINT"),
    ],
    "refunds": [
        ("id", "BIGINT"), ("order_id", "BIGINT"),
        ("status", "STRING"), ("amount_cents", "BIGINT"),
    ],
}
# New source columns are parsed even before they are present in Iceberg.
# An observed non-null value triggers an additive Iceberg ALTER TABLE.
OPTIONAL_FIELDS = {"customers": [("loyalty_tier", "STRING")]}
TOPIC_PREFIX = "commerce.commerce."
REQUIRED = {
    "customers": ["id", "name", "region", "email"],
    "orders": ["id", "customer_id", "status", "total_cents"],
    "payments": ["id", "order_id", "status", "amount_cents"],
    "refunds": ["id", "order_id", "status", "amount_cents"],
}
STATUSES = {
    "orders": ["placed", "fulfilled", "cancelled", "partially_refunded"],
    "payments": ["pending", "captured", "failed"],
    "refunds": ["pending", "completed", "failed"],
}
CHECKPOINT = "/opt/project/.state/checkpoints/debezium_to_iceberg"


def spark_session():
    return (SparkSession.builder.appName("enterprise-cdc-lakehouse")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def init_tables(spark):
    for namespace in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace}")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.bronze.cdc_events (
          event_id STRING, topic STRING, partition_id INT, source_offset BIGINT,
          payload STRING, event_time TIMESTAMP
        ) USING iceberg
    """)
    for table, fields in TABLES.items():
        cols = ", ".join(f"`{col}` {kind}" for col, kind in fields)
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS lake.silver.{table} (
              {cols}, source_offset BIGINT, deleted BOOLEAN
            ) USING iceberg
        """)


def _schema(table):
    map_types = {"BIGINT": T.LongType(), "STRING": T.StringType()}
    fields = [T.StructField(name, map_types[kind], True)
              for name, kind in TABLES[table] + OPTIONAL_FIELDS.get(table, [])]
    fields.extend([
        T.StructField("__deleted", T.StringType(), True),
        T.StructField("__op", T.StringType(), True),
        T.StructField("__lsn", T.LongType(), True),
    ])
    return T.StructType(fields)


def _silver_merge(spark, microbatch, table):
    topic = TOPIC_PREFIX + table
    source = microbatch.filter(F.col("topic") == topic)
    if source.limit(1).count() == 0:
        return
    if source.filter(F.col("partition_id") != 0).limit(1).count():
        raise ValueError("This lab requires one partition per CDC topic; see architecture docs")
    parsed = (source.withColumn("row", F.from_json(F.col("payload"), _schema(table)))
              .select("source_offset", "row.*"))
    if parsed.filter(F.col("id").isNull()).limit(1).count():
        raise ValueError(f"Malformed {table} event: no id; refusing checkpoint advancement")
    parsed = parsed.withColumn(
        "deleted", F.lower(F.coalesce(F.col("__deleted"), F.lit("false"))) == "true"
    )
    # Fail the microbatch before checkpointing when a source row violates the
    # explicit data contract. This is intentionally fail-fast, not a DLQ.
    missing = None
    for col in REQUIRED[table]:
        condition = F.col(col).isNull()
        missing = condition if missing is None else missing | condition
    bad = parsed.filter((~F.col("deleted")) & missing)
    if bad.limit(1).count():
        raise ValueError(f"Malformed {table} event: missing required fields")
    if table in STATUSES:
        if parsed.filter((~F.col("deleted")) & (~F.col("status").isin(STATUSES[table]))).limit(1).count():
            raise ValueError(f"Malformed {table} event: invalid status")
    if table in {"payments", "refunds"}:
        if parsed.filter((~F.col("deleted")) & (F.col("amount_cents") < 0)).limit(1).count():
            raise ValueError(f"Malformed {table} event: negative amount")
    if table == "orders":
        if parsed.filter((~F.col("deleted")) & (F.col("total_cents") < 0)).limit(1).count():
            raise ValueError("Malformed orders event: negative total")
    fields = [c for c, _ in TABLES[table]]
    # The initial Iceberg schema is intentionally minimal. Demonstrate actual
    # target schema evolution when the source introduces an additive column.
    for optional_name, optional_type in OPTIONAL_FIELDS.get(table, []):
        if optional_name not in spark.table(f"lake.silver.{table}").columns:
            if parsed.filter(F.col(optional_name).isNotNull()).limit(1).count():
                spark.sql(f"ALTER TABLE lake.silver.{table} "
                          f"ADD COLUMN `{optional_name}` {optional_type}")
                print(f"SCHEMA_EVOLVED table={table} column={optional_name}")
        if optional_name in spark.table(f"lake.silver.{table}").columns:
            fields.append(optional_name)
    window = Window.partitionBy("id").orderBy(F.desc("source_offset"))
    parsed = (parsed.withColumn("row_rank", F.row_number().over(window))
              .filter(F.col("row_rank") == 1)
              .select(*fields, "source_offset", "deleted"))
    temp_view = "updates_" + table
    parsed.createOrReplaceTempView(temp_view)
    update_cols = fields + ["source_offset", "deleted"]
    setters = ", ".join(f"t.`{col}` = s.`{col}`" for col in update_cols)
    names = ", ".join(f"`{col}`" for col in update_cols)
    values = ", ".join(f"s.`{col}`" for col in update_cols)
    spark.sql(f"""
        MERGE INTO lake.silver.{table} AS t
        USING {temp_view} AS s
        ON t.id = s.id
        WHEN MATCHED AND s.source_offset > t.source_offset THEN UPDATE SET {setters}
        WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})
    """)
    spark.catalog.dropTempView(temp_view)


def ingest(spark):
    init_tables(spark)
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", "redpanda:9092")
              .option("subscribePattern", r"commerce\.commerce\.(customers|orders|payments|refunds)")
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", os.environ.get("MAX_OFFSETS_PER_TRIGGER", "100000"))
              .option("failOnDataLoss", "true")
              .load())
    events = (source.filter(F.col("value").isNotNull())
              .select(
                  F.concat_ws(":", F.col("topic"), F.col("partition").cast("string"),
                              F.col("offset").cast("string")).alias("event_id"),
                  "topic", F.col("partition").alias("partition_id"),
                  F.col("offset").alias("source_offset"),
                  F.col("value").cast("string").alias("payload"),
                  F.col("timestamp").alias("event_time"),
              ))

    metrics_path = Path('/opt/project/artifacts/integration_ingest_metrics.jsonl')
    metrics_path.parent.mkdir(parents=True, exist_ok=True)

    def apply_batch(microbatch, batch_id):
        if microbatch.limit(1).count() == 0:
            return
        started = time.perf_counter()
        microbatch.persist()
        try:
            microbatch.createOrReplaceTempView("bronze_incoming")
            spark.sql("""
                MERGE INTO lake.bronze.cdc_events t USING bronze_incoming s
                ON t.event_id=s.event_id
                WHEN NOT MATCHED THEN INSERT
                (event_id,topic,partition_id,source_offset,payload,event_time)
                VALUES(s.event_id,s.topic,s.partition_id,s.source_offset,s.payload,s.event_time)
            """)
            spark.catalog.dropTempView("bronze_incoming")
            # Fail after the bronze Iceberg commit but before silver on demand.
            # Retrying the same Kafka offsets must converge without duplicates;
            # this is a local, single-use deterministic fault-injection switch.
            fault_flag = Path('/opt/project/.state/inject_failure_once')
            if fault_flag.exists():
                fault_flag.unlink()
                raise RuntimeError('INJECTED_FAILURE_AFTER_BRONZE_COMMIT')
            silver_started = time.perf_counter()
            for table in TABLES:
                _silver_merge(spark, microbatch, table)
            silver_seconds = time.perf_counter() - silver_started
            count = microbatch.count()
            elapsed = time.perf_counter() - started
            metric = {"batch_id": batch_id, "events": count,
                      "processing_seconds": round(elapsed, 3),
                      "silver_incremental_seconds": round(silver_seconds, 3),
                      "events_per_second": round(count / max(elapsed, 1e-9), 2),
                      "timestamp_utc": datetime.now(timezone.utc).isoformat()}
            with metrics_path.open('a') as f:
                f.write(json.dumps(metric) + '\n')
            print('MICROBATCH_COMMITTED', json.dumps(metric))
        finally:
            microbatch.unpersist()

    stream = (events.writeStream.foreachBatch(apply_batch)
              .option("checkpointLocation", CHECKPOINT)
              .trigger(availableNow=True).start())
    stream.awaitTermination()
    print("INGEST_COMPLETE", stream.lastProgress)


def full_refresh(spark):
    """Rebuild silver current state from *all* deduplicated bronze events.

    Baseline for an incremental-vs-full-refresh experiment. Unlike the
    incremental MERGE, this scans the entire event history at each invocation.
    It is deliberately expensive and not used by routine ingestion.
    """
    init_tables(spark)
    started = time.perf_counter()
    for table in TABLES:
        events = spark.table('lake.bronze.cdc_events').filter(
            F.col('topic') == TOPIC_PREFIX + table)
        parsed = (events.withColumn('record', F.from_json('payload', _schema(table)))
                  .select('source_offset', 'record.*'))
        window = Window.partitionBy('id').orderBy(F.desc('source_offset'))
        parsed = (parsed.withColumn('rn', F.row_number().over(window))
                  .filter(F.col('rn') == 1).drop('rn'))
        parsed = parsed.withColumn('deleted',
            F.lower(F.coalesce(F.col('__deleted'), F.lit('false'))) == 'true')
        select_cols = [c for c, _ in TABLES[table]]
        for optional_name, _ in OPTIONAL_FIELDS.get(table, []):
            if parsed.filter(F.col(optional_name).isNotNull()).limit(1).count():
                select_cols.append(optional_name)
        parsed.select(*select_cols, 'source_offset', 'deleted') \
            .createOrReplaceTempView('rebuild_' + table)
        spark.sql(f"""CREATE OR REPLACE TABLE lake.silver.{table} USING iceberg AS
                  SELECT * FROM rebuild_{table}""")
        spark.catalog.dropTempView('rebuild_' + table)
    elapsed = time.perf_counter() - started
    metrics = {'seconds': round(elapsed, 3),
               'timestamp_utc': datetime.now(timezone.utc).isoformat()}
    result_path = Path('/opt/project/artifacts/full_refresh_metrics.json')
    result_path.parent.mkdir(parents=True, exist_ok=True)
    result_path.write_text(json.dumps(metrics, indent=2) + '\n')
    print('FULL_REFRESH_COMPLETE', json.dumps(metrics))


def stats(spark):
    init_tables(spark)
    data = {'timestamp_utc': datetime.now(timezone.utc).isoformat(),
            'bronze_cdc_events': scalar(spark, 'SELECT COUNT(*) FROM lake.bronze.cdc_events')}
    data['silver_customer_columns'] = sorted(spark.table('lake.silver.customers').columns)
    for table in TABLES:
        data['silver_' + table] = scalar(spark, f'SELECT COUNT(*) FROM lake.silver.{table}')
        data['silver_active_' + table] = scalar(spark,
            f'SELECT COUNT(*) FROM lake.silver.{table} WHERE NOT deleted')
    for table in ('orders', 'payments', 'refunds'):
        data['silver_' + table + '_amount_cents'] = scalar(spark,
            f'SELECT COALESCE(SUM(' +
            ('total_cents' if table == 'orders' else 'amount_cents') +
            f'),0) FROM lake.silver.{table} WHERE NOT deleted')
    data['gold_scd2_customer_versions'] = scalar(spark,
        'SELECT COUNT(*) FROM lake.gold.dim_customer_scd2')
    data['gold_scd2_current_customers'] = scalar(spark,
        'SELECT COUNT(*) FROM lake.gold.dim_customer_scd2 WHERE is_current')
    data['gold_cash_cents'] = scalar(spark,
        'SELECT COALESCE(SUM(net_cash_cents),0) FROM lake.gold.order_cash_summary')
    report = Path('/opt/project/artifacts/integration_stats.json')
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(json.dumps(data, indent=2) + '\n')
    print('INTEGRATION_STATS', json.dumps(data, indent=2))


def models(spark):
    init_tables(spark)
    # Derive customer Type-2 versions from the immutable, deduplicated CDC log.
    # Ordering is Kafka offset, valid_to_offset is exclusive.
    spark.sql("""
      CREATE OR REPLACE TABLE lake.gold.dim_customer_scd2 USING iceberg AS
      WITH versions AS (
        SELECT
          CAST(get_json_object(payload, '$.id') AS BIGINT) customer_id,
          get_json_object(payload, '$.name') AS name,
          get_json_object(payload, '$.region') AS region,
          get_json_object(payload, '$.email') AS email,
          get_json_object(payload, '$.loyalty_tier') AS loyalty_tier,
          CASE WHEN lower(get_json_object(payload, '$.__deleted')) = 'true'
               THEN true ELSE false END AS is_deleted,
          source_offset AS valid_from_offset
        FROM lake.bronze.cdc_events
        WHERE topic='commerce.commerce.customers'
      ), sequenced AS (
        SELECT *,
          LEAD(valid_from_offset) OVER (
            PARTITION BY customer_id ORDER BY valid_from_offset
          ) AS valid_to_offset
        FROM versions
      )
      SELECT customer_id,name,region,email,loyalty_tier,
             valid_from_offset,valid_to_offset,
             (valid_to_offset IS NULL) AS is_current,is_deleted
      FROM sequenced
    """)
    # Cash movement model; do not call this GAAP/IFRS recognized revenue.
    spark.sql("""
      CREATE OR REPLACE TABLE lake.gold.order_cash_summary USING iceberg AS
      WITH p AS (
        SELECT order_id,
          SUM(CASE WHEN status='captured' AND NOT deleted THEN amount_cents ELSE 0 END)
            AS captured_cents
        FROM lake.silver.payments GROUP BY order_id
      ), r AS (
        SELECT order_id,
          SUM(CASE WHEN status='completed' AND NOT deleted THEN amount_cents ELSE 0 END)
            AS refunded_cents
        FROM lake.silver.refunds GROUP BY order_id
      )
      SELECT o.id AS order_id,o.customer_id,o.status,o.total_cents,
        COALESCE(p.captured_cents,0) AS captured_cents,
        COALESCE(r.refunded_cents,0) AS refunded_cents,
        COALESCE(p.captured_cents,0)-COALESCE(r.refunded_cents,0) AS net_cash_cents
      FROM lake.silver.orders o
      LEFT JOIN p ON p.order_id=o.id
      LEFT JOIN r ON r.order_id=o.id
      WHERE NOT o.deleted
    """)
    spark.sql("""
      CREATE OR REPLACE TABLE lake.gold.customer_cash_summary USING iceberg AS
      SELECT o.customer_id,
        SUM(o.captured_cents) AS captured_cents,
        SUM(o.refunded_cents) AS refunded_cents,
        SUM(o.net_cash_cents) AS net_cash_cents
      FROM lake.gold.order_cash_summary o
      GROUP BY o.customer_id
    """)
    print("MODELS_COMPLETE")


def scalar(spark, sql):
    return spark.sql(sql).first()[0]


def validate(spark):
    checks = {}
    checks["unique_event_ids"] = scalar(spark,
        "SELECT COUNT(*)=COUNT(DISTINCT event_id) FROM lake.bronze.cdc_events")
    checks["one_current_customer_version"] = scalar(spark, """
      SELECT COUNT(*)=0 FROM (
        SELECT customer_id FROM lake.gold.dim_customer_scd2
        GROUP BY customer_id HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) != 1
      )
    """)
    checks["no_negative_cash_moves"] = scalar(spark, """
      SELECT COUNT(*)=0 FROM lake.gold.order_cash_summary
      WHERE captured_cents < 0 OR refunded_cents < 0
    """)
    checks["refunds_do_not_exceed_captures"] = scalar(spark, """
      SELECT COUNT(*)=0 FROM lake.gold.order_cash_summary
      WHERE refunded_cents > captured_cents
    """)
    checks["gold_cash_math"] = scalar(spark, """
      SELECT COUNT(*)=0 FROM lake.gold.order_cash_summary
      WHERE net_cash_cents != captured_cents-refunded_cents
    """)
    # Compare independent source-of-truth financial totals to Iceberg. Source
    # and sink must be quiescent; concurrent writes may create transient drift.
    query = """(
      SELECT
        (SELECT COALESCE(SUM(amount_cents),0) FROM commerce.payments
         WHERE status='captured') AS captured_cents,
        (SELECT COALESCE(SUM(amount_cents),0) FROM commerce.refunds
         WHERE status='completed') AS refunded_cents
    ) t"""
    source = (spark.read.format("jdbc")
              .option("url", "jdbc:postgresql://postgres:5432/commerce")
              .option("dbtable", query)
              .option("user", os.environ.get("POSTGRES_USER", "demo"))
              .option("password", os.environ.get("POSTGRES_PASSWORD", "demo_password_change_me"))
              .option("driver", "org.postgresql.Driver")
              .load().first())
    captured = scalar(spark, """
        SELECT COALESCE(SUM(amount_cents),0) FROM lake.silver.payments
        WHERE status='captured' AND NOT deleted
    """)
    refunded = scalar(spark, """
        SELECT COALESCE(SUM(amount_cents),0) FROM lake.silver.refunds
        WHERE status='completed' AND NOT deleted
    """)
    checks["source_to_silver_captured"] = int(source["captured_cents"]) == int(captured)
    checks["source_to_silver_refunded"] = int(source["refunded_cents"]) == int(refunded)
    gold_net = scalar(spark, "SELECT COALESCE(SUM(net_cash_cents),0) FROM lake.gold.order_cash_summary")
    checks["source_to_gold_net_cash"] = int(gold_net) == int(source["captured_cents"] - source["refunded_cents"])
    # Financial totals alone can match despite lost, duplicated, or misclassified
    # records. Compare independent PostgreSQL and Iceberg entity aggregates.
    # Run after all writes settle; the test suite is not a transactional snapshot
    # across PostgreSQL and Iceberg.
    entity_details = {}
    for table in TABLE_SPEC:
        source_query = aggregate_sql(table, "source")
        source_metrics = (spark.read.format("jdbc")
            .option("url", "jdbc:postgresql://postgres:5432/commerce")
            .option("dbtable", f"({source_query}) AS source_aggregates")
            .option("user", os.environ.get("POSTGRES_USER", "demo"))
            .option("password", os.environ.get("POSTGRES_PASSWORD", "demo_password_change_me"))
            .option("driver", "org.postgresql.Driver").load().first().asDict())
        silver_metrics = spark.sql(aggregate_sql(table, "silver")).first().asDict()
        metric_checks = compare_aggregates(source_metrics, silver_metrics)
        checks[f"source_vs_iceberg_{table}_all_metrics"] = all(metric_checks.values())
        entity_details[table] = {
            "source": normalized_aggregates(source_metrics),
            "silver": normalized_aggregates(silver_metrics),
            "metric_checks": metric_checks,
        }
    checks["scd2_current_matches_silver"] = (
        scalar(spark, "SELECT COUNT(*) FROM lake.gold.dim_customer_scd2 "
               "WHERE is_current AND NOT is_deleted") ==
        scalar(spark, "SELECT COUNT(*) FROM lake.silver.customers WHERE NOT deleted")
    )
    report = {
        "entity_aggregate_reconciliation": entity_details,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "checks": {k: bool(v) for k, v in checks.items()},
        "source_captured_cents": int(source["captured_cents"]),
        "source_refunded_cents": int(source["refunded_cents"]),
        "gold_net_cash_cents": int(gold_net),
        "passed": all(checks.values()),
    }
    print("VALIDATION_REPORT", json.dumps(report, indent=2))
    output = Path("/opt/project/artifacts/integration_validation.json")
    output.parent.mkdir(exist_ok=True, parents=True)
    output.write_text(json.dumps(report, indent=2) + "\n")
    if not report["passed"]:
        raise AssertionError("Financial/source reconciliation failed; see report")


def inspect(spark):
    for tbl in ["lake.bronze.cdc_events", *[f"lake.silver.{t}" for t in TABLES],
                "lake.gold.dim_customer_scd2", "lake.gold.order_cash_summary"]:
        print("\nTABLE", tbl)
        spark.sql(f"SELECT * FROM {tbl} ORDER BY 1 LIMIT 20").show(truncate=False)


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in {"ingest", "models", "validate", "inspect", "stats", "full_refresh"}:
        raise SystemExit("Usage: pipeline.py {ingest|models|validate|inspect|stats|full_refresh}")
    spark = spark_session()
    try:
        globals()[sys.argv[1]](spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
