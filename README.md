# Enterprise CDC Lakehouse & Financial Reconciliation

[![CI](https://img.shields.io/badge/CI-GitHub_Actions-blue)](.github/workflows/ci.yml)
[![Python](https://img.shields.io/badge/Python-3.10%2B-blue)](pyproject.toml)
[![License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

> **Portfolio engineering lab, not a production service.** This repository demonstrates
> database change data capture, incremental Iceberg upserts, historical Type-2
> modeling, and financial source-to-target reconciliation. All data is synthetic.

## Highlights

- PostgreSQL logical replication with **Debezium** capturing inserts, updates, deletes and initial snapshots.
- A Kafka-compatible **Redpanda** broker (same Kafka wire protocol) receiving source-table topics.
- **Spark Structured Streaming** processing bounded CDC catch-ups into Apache Iceberg tables.
- **Bronze** immutable-identity event log; **silver** latest-state upserts / soft deletes; **gold** SCD2 customer history and order cash summaries.
- Idempotent retry behavior based on `(topic, partition, offset)`, with strict one-partition-per-table assumptions in this local lab.
- Source-to-Iceberg financial reconciliation: captured payments less completed refunds, calculated in **integer cents**.
- **10M+ event workload generator** with bounded PostgreSQL transactions, real updates/refunds, a strict distributed acceptance runner, controlled fault injection, and reproducible local correctness/performance benchmarks.
- Docker infrastructure, a local correctness oracle, CI, optional AWS S3 configuration and operational documentation.
- An **optional** Airflow DAG that is not deployed by default.

### System architecture

```mermaid
flowchart LR
    A[(PostgreSQL\ncommerce)] -->|WAL / logical replication| B[Debezium\nKafka Connect]
    B --> C[(Redpanda\nKafka topics)]
    C --> D[Spark Structured\nStreaming]
    D --> E[(Iceberg Bronze\nCDC events)]
    D --> F[(Iceberg Silver\ncurrent entity state)]
    E --> G[(Iceberg Gold\nCustomer SCD2)]
    F --> H[(Iceberg Gold\nOrder cash models)]
    I[(RustFS / S3 API)] --- E
    I --- F
    I --- G
    I --- H
    J[PostgreSQL source totals] --> K[Reconciliation tests]
    H --> K
```

The local object store uses **RustFS** (S3 compatible). The Iceberg REST catalog
stores metadata; the data and Iceberg files live in S3-compatible object storage.

### Workload definition

The sample commerce dataset contains customers, orders, payments and refunds.
Financial quantities are integer **cents**, not floating-point currency amounts.

**Net cash collected = captured payment amount − completed refund amount**.
This is **not** GAAP/IFRS revenue recognition. A refund or cancellation can
change cash movement without reflecting a recognized-revenue accounting policy.

## Start here: run the correctness reference without Docker

Requirements: Python 3.10+ and `pytest` for tests. The reference engine uses
SQLite from the Python standard library—**it is not Spark throughput**.

```bash
git clone YOUR_REPOSITORY_URL
cd enterprise-cdc-lakehouse
python -m venv .venv
source .venv/bin/activate        # On Windows: .venv\Scripts\activate
python -m pip install -e '.[dev]'
make test
make demo
make benchmark
```

`make demo` replays deterministic synthetic CDC changes, including a customer
update, a refund, a customer delete and a duplicate replay. Expected net cash:
**3,000 cents**; eight unique events and eight duplicates on replay.

`make benchmark` produces an **environment-specific SQLite oracle** performance
measurement. It must never be labeled Kafka/Spark throughput.

## Integration evidence: GitHub Actions (new)

After publishing the repository, open **Actions → Docker integration smoke -
real CDC path → Run workflow**. This manually runs a **small actual**
PostgreSQL → Debezium → Redpanda → Spark → Iceberg test, exercises a restart
after a deliberately failed microbatch, and checks independent source-to-sink
aggregates. The workflow has **not been run yet**; a green result is required
before we can cite the real distributed integration as tested.

**Do not conflate this small integration test with the separate 10M+ benchmark.**
That requires a dedicated Docker machine and an additional AWS S3 run to earn
the target portfolio claims. See [`docs/HARDENING_REPORT.md`](docs/HARDENING_REPORT.md).

## Run the full Docker-based pipeline

Requirements: Docker Engine + Docker Compose plugin, Python 3.10+, Bash,
`make`, ~12 GB RAM recommended, free ports **5432, 8080, 8083, 8181, 9000, 9001, 19092**, and ability to pull Java/Maven images and dependencies.
On Windows, use WSL2. `make` targets were designed for macOS/Linux/WSL2.

```bash
cp .env.example .env              # local-only credentials; .env is gitignored
make up                            # PostgreSQL, Redpanda, Connect, RustFS, Iceberg REST, Console
make register                      # register source connector; starts initial snapshot
make status                        # confirm RUNNING connector and task
make ingest                        # bounded Spark Kafka catch-up -> bronze + silver
make models                        # derive Iceberg SCD2 and financial gold tables
make validate                      # source-to-target payment/refund reconciliation
make inspect                       # view sample bronze/silver/gold rows
```

**Wait for the Debezium snapshot to finish before running `make ingest`.** The
first run downloads JARs, so initialization may be noticeably slower than later
runs. If the connector shows `FAILED`, inspect `docker compose logs connect`
and the connector status endpoint before continuing.

### Simulate a live source change

```bash
make mutate                        # customer change, payment status, refund, additive source column
make ingest
make models
make validate
make inspect
```

Expected source totals after the included mutation, starting from a clean
volume: captured = **13,200 cents**, refunded = **1,500 cents**, net cash =
**11,700 cents**. These are source data values, not measured execution results.

### Trigger larger workloads

```bash
# Smoke-scale actual PostgreSQL source writes, source CDC and Spark catch-up
make distributed-smoke

# 5M orders + 5M payments + 10k customers + later updates/refunds
# Requires a Docker machine with >=16 GiB RAM and ample free disk
make distributed-10m
```

Both commands run strict source-to-Iceberg acceptance tests and produce a
machine-readable `artifacts/distributed_verification.json` **only if all
checks pass**. Do not imply the full stack is proven until that report exists.
See [scale benchmark and AWS S3 setup](docs/SCALE_AND_AWS.md).

The standalone legacy smoke benchmark also remains available:

```bash
bash scripts/benchmark_run.sh 5000
```

The legacy helper inserts/upserts 5,000 orders and 5,000 payments, catches up CDC and
revalidates. It reports *end-to-end wall-clock duration including Spark startup*,
not isolated events/sec, and requires a running Docker stack and connector.
Repeat the run to demonstrate the **latest-state** tables and source totals are
unchanged by no-op upserts; some CDC connectors may still emit update events.
See [benchmark methodology](docs/BENCHMARKS.md) before publishing numbers.

To stop containers without losing data: `make down`.
To **irreversibly delete** the local volumes/checkpoints: `make reset`.

### Local service endpoints

| Service | Address | Purpose |
|---|---|---|
| Redpanda Console | http://localhost:8080 | Topics and connector monitoring |
| Kafka Connect | http://localhost:8083/connectors | Connector management |
| Iceberg REST | http://localhost:8181 | Catalog REST API |
| RustFS Console | http://localhost:9001 | S3-compatible object storage |
| PostgreSQL | localhost:5432 | Source database, `commerce` |
| Redpanda external Kafka | localhost:19092 | Kafka-compatible API |

## Repository structure

```text
.
├── src/cdc_lakehouse/        # Pure-Python CDC normalization and SQLite test oracle
├── spark_jobs/pipeline.py   # Kafka -> Iceberg bronze/silver/gold and reconciliation
├── infra/postgres/          # Source schema, mutations and benchmark workload
├── infra/debezium/          # Kafka Connect PostgreSQL connector configuration
├── infra/terraform/         # Optional private AWS S3 archive bucket (separate)
├── scripts/                 # Connector registration, Spark launcher, benchmark
├── airflow/dags/            # Optional Airflow orchestration, not in Compose
├── tests/                   # Correctness, idempotency and failure-case tests
├── docs/                    # Architecture, validation, benchmarks, runbook and decisions
├── .github/workflows/       # GitHub Actions unit/reference CI
├── docker-compose.yml       # All local distributed infrastructure services
├── Makefile                 # Developer workflow
└── pyproject.toml           # Installable Python package
```

## Correctness and failure semantics

| Concern | Design and limitation |
|---|---|
| CDC initial load | Debezium PostgreSQL `snapshot.mode=initial` |
| Deletes | Debezium's rewrite mode emits `__deleted=true`; silver retains soft tombstones |
| Event duplication | Bronze `MERGE` on topic/partition/offset; silver `MERGE` only newer offsets |
| Unexpected replay | Iceberg silver upserts are idempotent per entity offset |
| Source ordering | **One Kafka partition per source table**; no multi-partition ordering promise |
| Customer history | Gold SCD2 is deterministically rebuilt from deduplicated bronze change events |
| Malformed data | Invalid IDs and unexpected partitioning fail ingestion rather than advance checkpoint |
| Late updates | Kafka offset, not wall-clock arrival time, selects the current version |
| Checkpoints | Local mounted `.state` path for lab; would require durable shared state in production |
| Table atomicity | Each Iceberg table commit is atomic; **multi-table batches are not globally atomic** |
| Validation | Compare independent PostgreSQL cash totals with Iceberg silver/gold during quiescent periods |
| Security | Development credentials and localhost ports; **not production-ready** |

**Important:** The Docker/Spark integration path has not yet been verified in
this authoring environment, where Docker is unavailable. The pure-Python tests,
scale reference and demo were executed successfully. In a 5M-order local
reference experiment, **11.1M synthetic events were processed**, and an
incremental calculation was **62.4% faster** than a full refresh. These
numbers are **SQLite-only**, NOT distributed Spark/Kafka results. See
[verification evidence](PROJECT_STATUS.md) and
[integration checklist](docs/VALIDATION.md). Do not publish claims of
Kafka/Iceberg throughput or cluster recovery until a distributed report passes.

## Engineering documentation

- [Precisely what is implemented and verified](PROJECT_STATUS.md)
- [Strict evidence gate for the two target resume bullets](docs/RESUME_EVIDENCE_GATE.md)

- [Architecture, data flow, invariants and data contracts](docs/ARCHITECTURE.md)
- [Reproducible testing and full Docker integration checklist](docs/VALIDATION.md)
- [10M+ workload generation, distributed acceptance and AWS S3 setup](docs/SCALE_AND_AWS.md)
- [Performance measurement methodology](docs/BENCHMARKS.md)
- [Operational runbook and failure exercises](docs/RUNBOOK.md)
- [Architectural decisions and trade-offs](docs/DECISIONS.md)
- [Optional orchestration with Airflow](docs/ORCHESTRATION.md)
- [Interview questions and portfolio walkthrough](docs/INTERVIEW_GUIDE.md)
- [Security constraints](SECURITY.md)
- [Data dictionary](docs/DATA_DICTIONARY.md)
- [Publish to GitHub](docs/PUBLISH_TO_GITHUB.md)
- [Roadmap and deliberately unimplemented features](docs/ROADMAP.md)

## Reproducible release integrity

`RELEASE_MANIFEST.json` lists SHA-256 digests of the public source/docs/config
files in the downloadable archive. After extracting it, run
`python scripts/verify_release.py` to confirm no files were changed. This is
file-integrity checking, **not** a substitute for testing external services.

## Technical references

- [Debezium PostgreSQL CDC](https://debezium.io/documentation/reference/3.3/connectors/postgresql.html)
- [Debezium event flattening/delete handling](https://debezium.io/documentation/reference/3.3/transformations/event-flattening.html)
- [Spark 3.5 Structured Streaming Kafka connector](https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html)
- [Apache Iceberg Spark configuration](https://iceberg.apache.org/docs/latest/spark-configuration/)
- [RustFS container setup](https://docs.rustfs.com/en/installation/container/docker)

## License and provenance

MIT licensed source under [LICENSE](LICENSE). Use only synthetic data in public
repositories. If adapting the architecture for employment use, validate security,
operational cost, scale and intellectual-property requirements separately.

**Portfolio integrity:** Do not describe the optional Airflow or Terraform
examples as deployed, and do not add benchmark figures to a resume until they
have been measured from the integrated pipeline.
