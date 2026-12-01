# Real-Time E-commerce CDC Lakehouse

PostgreSQL → Debezium → Kafka → (planned) S3/Iceberg lakehouse on AWS.

CDC from an OLTP e-commerce schema, durable event transport, and a documented path to Bronze/Silver/Gold analytics. **M0 + M1 are runnable today** (seeded Postgres + Kafka/Debezium snapshot and live `c`/`u`/`d`). Bronze writer, Spark/Iceberg, Airflow, and AWS are designed but not implemented yet (M2+).

| | |
|---|---|
| **Status** | M0 + M1 complete · M2+ planned |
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
| **Bronze** *(planned)* | Immutable Debezium events + manifests in object storage |
| **Silver / Gold** *(planned)* | Iceberg current-state + SCD2, facts/dims/aggregates |

Local stack first; the AWS path is hybrid and cost-bounded (S3 + Glue + Athena — no always-on MSK/MWAA/EMR). Details: [`ARCHITECTURE.md`](ARCHITECTURE.md).

---

## Stack

| Area | Technology |
|---|---|
| Python / packaging | Python 3.13 · uv |
| Source | PostgreSQL 18.7 |
| CDC / transport | Debezium 3.7.1.Final · Kafka / Connect 4.3.1 |
| Java | Host tooling 27 · Connect image 23 · Glue 17 |
| Lakehouse *(planned)* | Spark 4.1.1 · Iceberg 1.11.0 · MinIO / S3 |
| Orchestration / AWS *(planned)* | Airflow 3.4.0 · Glue 6.0 · Athena · Terraform |
| Quality / CI | pytest · GitHub Actions |

Pins are intentional — no floating `latest` tags. Connect must not run on Java 27.

---

## Quick start (M0 + M1)

**Prerequisites:** Docker Compose, [uv](https://docs.astral.sh/uv/), `jq`, `curl`.

```bash
uv python pin 3.13
uv sync
cp .env.example .env
# Set POSTGRES_PASSWORD, SOURCE_DB_PASSWORD, and CDC_DB_PASSWORD to local-only values.
```

### M0 — Postgres + seed

```bash
docker compose up -d postgres-source   # or: make up-postgres
uv run ecommerce-migrate
uv run ecommerce-seed --profile smoke --seed 42 --truncate
# optional: uv run ecommerce-seed --profile baseline --seed 42 --truncate
```

Seed reports: `reports/seed-report-<profile>-<seed>.json`.

### M1 — Kafka + Debezium CDC

Seed **before** the first connector start. Do not run the transaction simulator during the snapshot demo.

```bash
make m1-demo
```

Or step by step:

```bash
make up-m1                 # postgres + kafka + kafka-connect (Java 23)
make wait-m1
make seed-smoke            # or reuse an existing seed
make cdc-prereqs
make register-connector
make verify-snapshot       # op=r on all seven topics
make verify-cdc-ops        # live insert/update/delete → c/u/d
```

Without Make:

```bash
docker compose up -d --build postgres-source kafka kafka-connect
bash scripts/wait_for_services.sh
uv run ecommerce-seed --profile smoke --seed 42 --truncate
bash scripts/ensure_cdc_prereqs.sh
bash scripts/register_connector.sh
bash scripts/verify_snapshot.sh
bash scripts/verify_cdc_ops.sh
```

Topics: `ecommerce.public.{customers,sellers,products,orders,order_items,payments,inventory}`.  
Host endpoints: `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092`, `DEBEZIUM_CONNECT_URL=http://127.0.0.1:8083`.

```bash
make down                  # stop, keep volumes
docker compose down --volumes   # destructive reset
```

---

## Status

| Milestone | State |
|---|---|
| Docs (PRD, architecture, pipelines, tests, recovery) | Done |
| **M0** — migrations + deterministic Faker seed | Done |
| **M1** — Kafka/Connect + Debezium snapshot + live CDC | Done |
| Transaction simulator | Planned |
| **M2+** — Bronze writer, Spark/Iceberg, Airflow, tests, Terraform/AWS | Planned |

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

---

## Notes

- Synthetic data only — never commit `.env` or real credentials.
- Local Kafka is single-broker (RF=1) for development.
- Reference / learning stack, not a production commerce platform.
