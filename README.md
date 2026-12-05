# Real-Time E-commerce CDC Lakehouse

PostgreSQL → Debezium → Kafka → MinIO Bronze → Spark/Iceberg Silver+Gold (local) → (planned) AWS.

CDC from an OLTP e-commerce schema with durable Kafka transport, immutable Bronze landing, and local lakehouse processing. **M0–M5 are runnable today**. AWS Glue/Athena remain M6+.

| | |
|---|---|
| **Status** | M0–M5 complete · M6+ planned |
| **Run locally** | Docker Compose · uv · Make |
| **Delivery model** | At-least-once + deterministic dedupe / idempotent processing (not distributed exactly-once) |

---

## Architecture

```mermaid
flowchart TD
    subgraph Source[Transactional source]
        Faker[Faker seed]
        Sim[Transaction simulator]
        PG[(PostgreSQL)]
        Faker -->|historical rows| PG
        Sim -->|SQL transactions| PG
    end

    PG -->|WAL| DBZ[Debezium]
    DBZ --> Kafka[(Kafka)]
    Kafka --> Writer[Bronze writer]
    Writer --> Bronze[(MinIO / S3)]
    Bronze --> Spark[PySpark]
    Spark --> Silver[(Iceberg Silver)]
    Silver --> Gold[(Iceberg Gold)]
    Gold --> Query[Spark SQL / Athena]
    Airflow[Airflow] -. orchestrates .-> Spark
```

| Layer | Role |
|---|---|
| **Source** | PostgreSQL OLTP (`customers`, `sellers`, `products`, `orders`, `order_items`, `payments`, `inventory`) |
| **CDC** | Debezium snapshot + ongoing WAL capture → Kafka topics `ecommerce.public.*` |
| **Bronze** | Immutable Debezium JSONL.gz + manifests in MinIO (`bronze/source=postgres/...`) |
| **Silver / Gold** | Iceberg `*_current` MERGE + `customer_history` (SCD2) + Gold facts/dims/aggregates + DQ gates |

Local stack first; the AWS path is hybrid and cost-bounded (S3 + Glue + Athena — no always-on MSK/MWAA/EMR). Details: [`ARCHITECTURE.md`](ARCHITECTURE.md).

---

## Stack

| Area | Technology |
|---|---|
| Python / packaging | Python 3.13 · uv |
| Source | PostgreSQL 18.7 |
| CDC / transport | Debezium 3.7.1.Final · Kafka / Connect 4.3.1 |
| Java | Host tooling 27 · Connect image 23 · Glue 17 |
| Object store | MinIO `RELEASE.2025-09-07T16-13-09Z` (built from source; CE images no longer published) |
| Lakehouse | Spark 4.1.1 · Iceberg 1.11.0 · HadoopCatalog on MinIO |
| Orchestration | Airflow 3.4.0 (LocalExecutor Compose overlay) |
| AWS *(planned M6)* | Glue 6.0 · Athena · Terraform |
| Quality / CI | pytest · GitHub Actions |

Pins are intentional — no floating `latest` tags. Connect must not run on Java 27.

---

## Quick start

**Prerequisites:** Docker Compose, [uv](https://docs.astral.sh/uv/), `jq`, `curl`.

```bash
uv python pin 3.13
uv sync --extra dev
cp .env.example .env
# Set POSTGRES_PASSWORD, SOURCE_DB_PASSWORD, CDC_DB_PASSWORD, MINIO_ROOT_PASSWORD.
# If host 5432 is taken, keep SOURCE_DB_PORT=5433 (default in .env.example).
```

### M0 — Postgres + seed

```bash
make up-postgres
uv run ecommerce-migrate
uv run ecommerce-seed --profile smoke --seed 42 --truncate
```

### M1 — Kafka + Debezium CDC

Seed **before** the first connector start.

```bash
make m1-demo
# or: make up-m1 && make wait-m1 && make seed-smoke && make cdc-prereqs \
#        && make register-connector && make verify-snapshot && make verify-cdc-ops
```

### M2 — Bronze landing (MinIO)

```bash
make up-m2                 # builds MinIO from pinned source tag (first build is slow)
make wait-m2
make bootstrap-minio
make bronze-fi             # FI-BRZ-003/004 offset-after-manifest drills
# Land CDC into Bronze (finite run):
BRONZE_BATCH_MAX_RECORDS=100 BRONZE_BATCH_MAX_AGE_SECONDS=5 BRONZE_MAX_RUNTIME_SECONDS=90 \
  make bronze-writer
make verify-bronze
```

Or: `make m2-demo` (starts MinIO stack, runs FI drills, short writer pass, verifies manifests).

### M3 — Lakehouse processing (Spark + Iceberg)

Requires a host JDK (17+; Java 19 works locally) and Bronze manifests already in MinIO.

```bash
uv sync --extra dev --extra spark
make ensure-spark-jars
make process-bronze          # Bronze manifests → Silver *_current + Gold starters
make verify-silver
make process-bronze-replay   # same inputs; MERGE/markers stay idempotent
```

Or: `make m3-demo` (process → verify → force replay → verify).

### M4 — Data reliability

Extends processing with SCD Type 2 `customer_history`, `fact_inventory_movements`, Gold dims/aggregates, critical DQ gates (block success markers), and a Postgres transaction simulator for live CDC.

```bash
# Unit coverage for SCD2 / movements / DQ / simulator
make test-m4

# Live SQL load against Postgres (stack must be up + seeded)
make simulate-smoke
# or: make simulate SIMULATOR_PROFILE=smoke SIMULATOR_RATE=2 SIMULATOR_DURATION=30

# After Bronze has data (and optionally after simulate + bronze-writer):
make process-bronze
make verify-m4
make process-bronze-replay
make verify-m4
```

Or: `make m4-demo` (unit tests → process → verify-m4 → force replay → verify-m4).

### M5 — Orchestration & ops (Airflow)

Slim Airflow 3.4.0 LocalExecutor overlay (`docker-compose.airflow.yml`) with DAGs that call existing Make/CLI stages. Metadata DB is isolated from the CDC source.

```bash
make test-m5                 # DAG parse/import unit tests
make airflow-up              # postgres-airflow + api-server + scheduler + dag-processor
make airflow-list
make airflow-trigger         # ecommerce_lakehouse (paused→unpaused + trigger)
make pipeline-health
# Or: make m5-demo
```

UI: http://127.0.0.1:8080 (default `airflow` / `airflow`). Ops guide: [`orchestration/OPS_RUNBOOK.md`](orchestration/OPS_RUNBOOK.md). Spark/Bronze CLIs still run on the host (same as M2–M4); see the runbook for the host bridge.

Host endpoints: Kafka `127.0.0.1:9092`, Connect `127.0.0.1:8083`, MinIO API `127.0.0.1:9000`, console `127.0.0.1:9001`, Airflow `127.0.0.1:8080`.

```bash
make airflow-down               # stop Airflow overlay only
make down                       # stop, keep volumes
docker compose down --volumes   # destructive reset (includes Airflow metadata volume)
```

---

## Status

| Milestone | State |
|---|---|
| Docs (PRD, architecture, pipelines, tests, recovery) | Done |
| **M0** — migrations + deterministic Faker seed | Done |
| **M1** — Kafka/Connect + Debezium snapshot + live CDC | Done |
| **M2** — MinIO + Bronze writer + manifests + FI-BRZ drills | Done |
| **M3** — Spark/Iceberg Silver current-state + starter Gold | Done |
| **M4** — Dedupe, SCD2, inventory movements, DQ suite, simulator | Done |
| **M5** — Airflow DAGs, health/metrics hooks, ops runbook | Done |
| AWS Glue/Athena demo | Planned (M6) |

---

## Docs

| Document | Purpose |
|---|---|
| [`PRD.md`](PRD.md) | Scope, requirements, acceptance |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Components, data flow, decisions |
| [`DATABASE_DESIGN.md`](DATABASE_DESIGN.md) | Schema, CDC contract, Silver/Gold models |
| [`INGESTION_PIPELINE.md`](INGESTION_PIPELINE.md) | Seed, Debezium, Kafka, Bronze writer |
| [`PROCESSING_PIPELINE.md`](PROCESSING_PIPELINE.md) | Spark, Iceberg, replay |
| [`DEPLOYMENT.md`](DEPLOYMENT.md) | Compose, AWS hybrid, Terraform, cost controls |
| [`TESTING_STRATEGY.md`](TESTING_STRATEGY.md) | Test levels, invariants, failure injection |
| [`FAILURE_RECOVERY.md`](FAILURE_RECOVERY.md) | Recovery procedures and evidence |
| [`orchestration/OPS_RUNBOOK.md`](orchestration/OPS_RUNBOOK.md) | Trigger / monitor / retry / debug Airflow |
| [`monitoring/README.md`](monitoring/README.md) | Health probes and metrics stubs |

---

## Notes

- Synthetic data only — never commit `.env` or real credentials.
- Local Kafka is single-broker (RF=1) for development.
- Bronze offsets commit only after object + manifest are durable.
- Processing contract `1.1.0` covers M4 tables/gates; force-replay reprocesses under the new contract when markers are versioned.
- Connector reset can republish the same logical change at a new Kafka offset (different `event_id`); use documented rebuild/source-position reconciliation — not silent event-id dedupe.
- Reference / learning stack, not a production commerce platform.
