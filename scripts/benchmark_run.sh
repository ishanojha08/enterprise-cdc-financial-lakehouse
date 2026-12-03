#!/usr/bin/env bash
set -euo pipefail
rows="${1:-5000}"
if ! [[ "$rows" =~ ^[1-9][0-9]*$ ]]; then
  echo 'usage: scripts/benchmark_run.sh POSITIVE_INTEGER' >&2
  exit 2
fi
mkdir -p artifacts
start="$(date +%s)"
docker compose exec -T postgres psql -U "${POSTGRES_USER:-demo}" -d "${POSTGRES_DB:-commerce}" -v ON_ERROR_STOP=1 -v "rows=$rows" < infra/postgres/003_load_test.sql
bash scripts/spark-submit.sh ingest
bash scripts/spark-submit.sh models
bash scripts/spark-submit.sh validate
end="$(date +%s)"
echo "Total elapsed wall-clock seconds: $((end-start)) for $rows orders + $rows payments"
echo 'This duration INCLUDES initialization and Spark startup; it is not pure streaming throughput.'
