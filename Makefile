SHELL := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help install test lint demo benchmark up register status ingest models validate inspect stats full-refresh workload-small workload-10m workload-mutations inject-failure distributed-smoke distributed-10m mutate down reset

help:
	@echo 'Local reference: make install | make test | make demo | make benchmark'
	@echo 'Docker CDC:      make up | make register | make ingest | make models | make validate'
	@echo 'Changes:         make mutate; make ingest; make models; make validate'
	@echo 'Ops:             make status | make inspect | make down | make reset'
	@echo 'Scale:           make distributed-smoke | make distributed-10m'

install:
	python -m pip install -e '.[dev]'

test:
	python -m pytest

lint:
	python -m ruff check src tests scripts

demo:
	PYTHONPATH=src python -m cdc_lakehouse demo

benchmark:
	PYTHONPATH=src python -m cdc_lakehouse benchmark --events 5000

up:
	docker compose up -d postgres redpanda connect rustfs bucket-init iceberg-rest console

register:
	python scripts/register_connector.py

status:
	@curl -fsS http://localhost:8083/connectors/postgres-commerce-cdc/status || true
	@echo

ingest:
	bash scripts/spark-submit.sh ingest

models:
	bash scripts/spark-submit.sh models

validate:
	bash scripts/spark-submit.sh validate

inspect:
	bash scripts/spark-submit.sh inspect

stats:
	bash scripts/spark-submit.sh stats

full-refresh:
	bash scripts/spark-submit.sh full_refresh

workload-small:
	python scripts/generate_postgres_workload.py --orders 5000 --phase both

workload-10m:
	python scripts/generate_postgres_workload.py --orders 5000000 --phase bootstrap

workload-mutations:
	python scripts/generate_postgres_workload.py --orders 5000000 --phase mutations

inject-failure:
	mkdir -p .state && touch .state/inject_failure_once

# Requires a Docker-capable runner with adequate memory/disk, and will pull images.
distributed-smoke:
	python scripts/run_distributed_verification.py --orders 1000 --batch-size 500 --customers 100 --fault-test

distributed-10m:
	python scripts/run_distributed_verification.py --orders 5000000 --batch-size 50000 --customers 10000 --fault-test

mutate:
	docker compose exec -T postgres psql -U $${POSTGRES_USER:-demo} -d $${POSTGRES_DB:-commerce} -v ON_ERROR_STOP=1 < infra/postgres/002_mutations.sql

down:
	docker compose down

reset:
	@echo 'WARNING: removes local Docker volumes and .state. Ctrl-C to abort.'
	@sleep 3
	docker compose down -v
	rm -rf .state
