#!/usr/bin/env bash
set -euo pipefail
# Docker Compose reads .env for container substitution but Bash does not.
# Load only recognized simple KEY=VALUE settings without executing shell code.
# Exported process environment takes precedence over developer-local .env.
if [[ -f .env ]]; then
  while IFS= read -r line || [[ -n "$line" ]]; do
    [[ -z "$line" || "$line" =~ ^[[:space:]]*# ]] && continue
    [[ "$line" == *=* ]] || continue
    key="${line%%=*}"
    value="${line#*=}"
    case "$key" in
      AWS_REGION|AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|AWS_SESSION_TOKEN|S3_WAREHOUSE|S3_ENDPOINT|S3_PATH_STYLE)
        if [[ -z "${!key+x}" ]]; then
          value="${value%$'\r'}"
          if [[ "$value" == \"*\" || "$value" == \'*\' ]]; then
            value="${value:1:${#value}-2}"
          fi
          export "$key=$value"
        fi
        ;;
    esac
  done < .env
fi
mode="${1:-}"
if [[ ! "$mode" =~ ^(ingest|models|validate|inspect|stats|full_refresh)$ ]]; then
  echo "Usage: $0 {ingest|models|validate|inspect|stats|full_refresh}" >&2
  exit 2
fi
mkdir -p .state/checkpoints
# Apache Spark 3.5.6 / Scala 2.12, Iceberg 1.10.0. First run downloads Maven JARs.
docker compose run --rm spark \
  "/opt/spark/bin/spark-submit --master local[2] \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0,org.apache.iceberg:iceberg-aws-bundle:1.10.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.postgresql:postgresql:42.7.7 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=rest \
  --conf spark.sql.catalog.lake.uri=http://iceberg-rest:8181 \
  --conf spark.sql.catalog.lake.warehouse=${S3_WAREHOUSE:-s3://warehouse/} \
  --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO \
  --conf spark.sql.catalog.lake.s3.endpoint=${S3_ENDPOINT:-http://rustfs:9000} \
  --conf spark.sql.catalog.lake.s3.path-style-access=${S3_PATH_STYLE:-true} \
  --conf spark.sql.catalog.lake.s3.region=${AWS_REGION:-us-east-1} \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.sql.adaptive.enabled=true \
  /opt/project/spark_jobs/pipeline.py $mode"
