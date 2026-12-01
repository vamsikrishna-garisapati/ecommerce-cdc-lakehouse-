# Real-Time E-commerce CDC Lakehouse

> **A portfolio-grade Data Engineering platform demonstrating PostgreSQL Change Data Capture (CDC), Kafka ingestion, an S3-based lakehouse, PySpark processing, Apache Iceberg, and AWS analytics.**

| Project status | M0 + M1 complete (PostgreSQL seed + Kafka/Debezium snapshot and live CDC); Bronze writer / Spark pending (M2+) |
|---|---|
| Target roles | Data Engineer I · Associate Data Engineer · Python Data Engineer · AWS Data Engineer |
| Experience focus | 1–3 years |
| Primary cloud | AWS |
| Local environment | Docker Compose · PostgreSQL · Debezium · Kafka · MinIO · Spark · Airflow |
| Delivery model | At-least-once delivery with deterministic deduplication and idempotent processing |

---

## 1. Overview

The **Real-Time E-commerce CDC Lakehouse** is a hands-on project for building a reliable analytical data platform from an operational e-commerce database.

An e-commerce business continuously changes customer profiles, products, orders, payments, and inventory. Repeatedly extracting full tables can be inefficient, while running analytical queries directly against the transactional database can interfere with operational workloads.

This project demonstrates an alternative:

1. Generate realistic historical records and load them into PostgreSQL.
2. Capture committed inserts, updates, and deletes from PostgreSQL's write-ahead log (WAL) using Debezium.
3. Transport change events through Apache Kafka.
4. Persist the raw events and ingestion metadata to an immutable Bronze layer in object storage.
5. Use PySpark to incrementally transform events into Apache Iceberg Silver and Gold tables.
6. Orchestrate processing and validation with Apache Airflow.
7. Query curated datasets locally or through AWS Glue Data Catalog and Amazon Athena.

The platform is designed to be reproducible, observable, testable, and inexpensive to demonstrate. Most development services run locally. AWS is used selectively for a cloud integration demonstration.

**Milestones M0 and M1 are implemented:** local PostgreSQL via Docker Compose, versioned source migrations, deterministic Faker seed (`smoke` / `baseline`), Kafka 4.3.1 (KRaft), Kafka Connect on Java 23 with Debezium PostgreSQL connector 3.7.1.Final, and snapshot plus live `c`/`u`/`d` verification. Bronze writer, Spark/Iceberg, Airflow, and AWS remain design-complete but not yet runnable (M2+).

## 2. Goals

The project aims to demonstrate that its author can:

- Design a relational OLTP schema with primary keys, foreign keys, constraints, and useful indexes.
- Generate reproducible synthetic datasets with valid relationships and business rules.
- Configure PostgreSQL logical replication and Debezium CDC.
- Work with Kafka topics, keys, partitions, offsets, and replay behavior.
- Build a durable Bronze ingestion writer with immutable objects and completion manifests.
- Develop incremental PySpark transformations and optimize distributed processing.
- Model current-state and historical data, including Customer SCD Type 2.
- Build fact tables, dimensions, and business aggregates using Apache Iceberg.
- Orchestrate workflows, validate data quality, reconcile source and target data, and recover from failures.
- Deploy a bounded AWS demonstration using S3, AWS Glue, Glue Data Catalog, and Athena.

## 3. Architecture at a glance

```mermaid
flowchart TD
    subgraph Source[Transactional source]
        Faker[Python Faker seed generator]
        Sim[Python transaction simulator]
        PG[(PostgreSQL OLTP)]
        Faker -->|Initial historical rows| PG
        Sim -->|Committed SQL transactions| PG
    end

    PG -->|WAL / logical replication| DBZ[Debezium PostgreSQL connector]
    DBZ -->|CDC records| Kafka[(Apache Kafka)]
    Kafka --> Writer[Python Bronze writer]
    Writer -->|Immutable data objects + manifests| Bronze[(MinIO / Amazon S3 — Bronze)]

    Bronze --> Spark[PySpark processing]
    Spark --> Silver[(Apache Iceberg — Silver)]
    Silver --> Gold[(Apache Iceberg — Gold)]
    Gold --> Query[Local Spark SQL / Amazon Athena]

    Airflow[Apache Airflow] -. orchestrates .-> Spark
    Airflow -. triggers quality gates .-> Quality[Data quality and reconciliation]
```

### Data layers

| Layer | Purpose | Expected contents |
|---|---|---|
| **Bronze** | Preserve the incoming source-change history | Original Debezium events, source metadata, Kafka coordinates, ingestion metadata, immutable objects, and manifests |
| **Silver** | Provide clean, typed, deduplicated data | Current-state Iceberg tables for source entities, Customer SCD Type 2 history, and inventory movement derivation |
| **Gold** | Serve documented business questions | Fact tables, dimensions, and analytical aggregates |

### Local development and AWS demonstration

**Local development** uses Docker Compose for PostgreSQL, Kafka, Kafka Connect/Debezium, MinIO, and supporting services. Local Spark and an Iceberg Hadoop catalog are used for processing. Airflow orchestrates the downstream processing workflow.

**AWS demonstration** is intentionally hybrid and cost-controlled:

- The source database, Debezium, Kafka, and Bronze writer may remain on the developer machine.
- The Bronze writer uploads data to a private Amazon S3 bucket.
- An on-demand AWS Glue Spark job processes Iceberg data in S3.
- AWS Glue Data Catalog stores table metadata.
- Amazon Athena queries curated datasets.
- CloudWatch captures AWS job logs.

The MVP does not require continuously running MSK, MWAA, EMR, or DMS infrastructure.

## 4. Source data

PostgreSQL is the **single source of truth** for the e-commerce business domain.

### Entities

| Source table | Description |
|---|---|
| `customers` | Synthetic customer profiles |
| `sellers` | Marketplace seller records |
| `products` | Products associated with sellers |
| `orders` | Customer orders and lifecycle status |
| `order_items` | Product-level order lines |
| `payments` | Payment attempts, outcomes, and refunds |
| `inventory` | Product stock by warehouse |

### Data generation strategy

- **Python Faker** generates initial historical records with project-owned rules.
- A fixed random seed makes test datasets reproducible.
- A separate Python transaction simulator creates ongoing business activity by executing SQL against PostgreSQL.
- Debezium captures committed changes from PostgreSQL WAL. Neither the seed generator nor the transaction simulator publishes CDC records directly to Kafka.
- The optional Olist Brazilian E-Commerce dataset may be evaluated as an additional historical source. It is not required for the MVP and does not generate ongoing changes by itself.

### Planned dataset profiles

| Profile | Purpose |
|---|---|
| `smoke` | Small, quick dataset for schema and integration checks |
| `baseline` | Normal end-to-end portfolio demonstration; approximately 119,500+ rows across the seven source tables, with dependent row counts varying by generated relationships |
| `benchmark` | Configurable larger volumes for measured Spark and pipeline performance tests |

The baseline target is a development workload, not a claim about real e-commerce company volumes. Actual generated row counts must be recorded in the seed-run report.

## 5. Technology stack

| Area | Technology | Role |
|---|---|---|
| Programming | Python | Data generation, transaction simulator, Bronze writer, and utilities |
| Source database | PostgreSQL | Operational source of truth and WAL |
| CDC | Debezium PostgreSQL connector | Initial snapshot and ongoing change capture |
| Event transport | Apache Kafka | Durable, keyed CDC event transport |
| Local object storage | MinIO | S3-compatible development storage |
| Cloud object storage | Amazon S3 | Bronze data and Iceberg warehouse storage |
| Distributed processing | Apache Spark / PySpark | Event normalization, deduplication, transformations, and modelling |
| Table format | Apache Iceberg | Transactional analytical tables and table metadata |
| Local catalog | Iceberg HadoopCatalog | Local development catalog |
| AWS catalog | AWS Glue Data Catalog | Cloud table metadata |
| Orchestration | Apache Airflow | Processing scheduling, dependencies, retries, and quality workflow |
| Local analytics | Spark SQL | Query local Iceberg tables |
| Cloud analytics | Amazon Athena | Query Iceberg tables in AWS |
| Data quality | pytest and Spark assertions | Automated correctness and data-quality validation |
| Python packaging | uv | `pyproject.toml` + `uv.lock`; `uv run` for CLIs and tests |
| Infrastructure | Docker Compose and Terraform | Local services and selected AWS resources |
| CI/CD | GitHub Actions | Static checks, tests, and controlled deployment workflows |

### Pinned version matrix

| Component | Pin |
|---|---|
| Python | 3.13 (via uv) |
| PostgreSQL | 18.7 |
| Kafka / Kafka Connect | 4.3.1 |
| Debezium | 3.7.1.Final |
| Java (host tooling) | 27 |
| Java (Kafka broker + Connect images) | 23 |
| Java (AWS Glue) | 17 (platform-managed) |
| Spark (local) | 4.1.1 |
| Iceberg | 1.11.0 |
| AWS Glue | 6.0 |
| Airflow | 3.4.0 |

Do not use floating `latest` image tags. Kafka Connect must not run on Java 27 — the Kafka compatibility matrix documents Connect/Server on Java 17 and 23 only.

## 6. Key engineering requirements

This project is designed to demonstrate more than a happy-path ETL job.

### CDC and ingestion

- Initial snapshot followed by ongoing WAL-based change capture.
- Support Debezium snapshot (`r`), create (`c`), update (`u`), delete (`d`), and Kafka tombstone handling where applicable.
- Key records by source primary key and preserve source and Kafka metadata.
- Write immutable JSONL/GZIP Bronze objects with validated completion manifests.
- Disable automatic Kafka offset commits in the Bronze writer.
- Advance offsets only after the data object and its completion manifest are durable.

### Processing and lakehouse correctness

- Normalize Debezium envelopes with explicit schemas and type conversion.
- Deduplicate by deterministic event identity and apply per-key ordering rules.
- Use idempotent Iceberg writes so replays do not create duplicate business effects.
- Preserve source delete information in Bronze and apply the documented Silver deletion policy.
- Maintain Customer SCD Type 2 history.
- Derive inventory movement records from the source before/after images.
- Process deterministic, bounded manifest sets per run.
- Validate quality and reconciliation before marking a batch successful.

### Delivery guarantee

The platform uses **at-least-once delivery with deterministic deduplication and idempotent downstream processing**. It does not claim a distributed exactly-once transaction across PostgreSQL, Kafka, object storage, Spark, and multiple Iceberg tables. Each Iceberg table commit is atomic at the table level; a group of writes across multiple tables is not one global transaction. Recovery logic must account for partial commits.

## 7. Planned analytical outputs

The Gold layer is expected to include:

| Table | Intended use |
|---|---|
| `fact_orders` | Order-level analysis |
| `fact_order_items` | Product and line-item sales analysis |
| `fact_payments` | Payment outcomes and refund analysis |
| `fact_inventory_movements` | Auditable stock changes over time |
| `dim_customer` | Customer attributes with SCD Type 2 history |
| `dim_product` | Product and category analysis |
| `daily_sales` | Daily revenue and order aggregates |
| `payment_performance` | Payment success and failure metrics |

Each dataset must have a documented grain, keys, metric definitions, and quality rules in `DATABASE_DESIGN.md` and `PROCESSING_PIPELINE.md`.

## 8. Repository structure

The intended repository layout is:

```text
ecommerce-cdc-lakehouse/
├── README.md
├── PRD.md
├── ARCHITECTURE.md
├── DATABASE_DESIGN.md
├── INGESTION_PIPELINE.md
├── PROCESSING_PIPELINE.md
├── DEPLOYMENT.md
├── TESTING_STRATEGY.md
├── FAILURE_RECOVERY.md
├── pyproject.toml
├── uv.lock
├── docker-compose.yml
├── .env.example
├── .gitignore
├── database/
│   ├── migrations/
│   └── seed/
├── ingestion/
│   ├── debezium/
│   ├── kafka/
│   ├── transaction_simulator/
│   └── bronze_writer/
├── processing/
│   ├── spark/
│   ├── bronze_to_silver/
│   └── silver_to_gold/
├── orchestration/
│   └── airflow/
├── data_quality/
├── sql/
├── tests/
│   ├── unit/
│   ├── component/
│   ├── integration/
│   ├── resilience/
│   ├── aws/
│   ├── performance/
│   └── fixtures/
├── monitoring/
├── infrastructure/
│   └── terraform/
└── .github/
    └── workflows/
```

This is the intended structure, not a claim that every directory or executable file is already present. Package names, service names, CLI entrypoints, and Compose profiles will be finalized as implementation lands. Keep the logical separation between source ingestion, processing, orchestration, infrastructure, tests, and documentation.

## 9. Getting started

### Current repository status

**M0 and M1 are available locally.** You can start `postgres-source`, seed data, bring up Kafka + Kafka Connect (Debezium 3.7.1.Final on Java 23), register the connector, and verify snapshot `r` plus live `c`/`u`/`d` events on all seven `ecommerce.public.*` topics. Bronze writer, Spark, Airflow, and AWS paths remain M2+.

### Prerequisites

- Docker Engine and Docker Compose plugin.
- [uv](https://docs.astral.sh/uv/) for Python environments and dependency locking (`uv python pin 3.13`).
- `jq` and `curl` (used by M1 connector/verify scripts).
- Git.
- Optional later: JDK 27 (host tooling), AWS CLI.

### M0 — local source database and seed

```bash
# 1. Python toolchain
uv python pin 3.13
uv sync

# 2. Local secrets (never commit .env)
cp .env.example .env
# Edit POSTGRES_PASSWORD, SOURCE_DB_PASSWORD, and CDC_DB_PASSWORD to unique local-only values.

# 3. Validate Compose and start PostgreSQL 18.7
# SOURCE_DB_PORT in .env is the host loopback publish port (default example: 5433).
docker compose config
docker compose up -d postgres-source
docker compose ps

# 4. Migrations (also applied automatically on first volume init)
uv run ecommerce-migrate

# 5. Smoke seed (deterministic) + FK validation report
uv run ecommerce-seed --profile smoke --seed 42 --truncate

# 6. Optional portfolio baseline seed
uv run ecommerce-seed --profile baseline --seed 42 --truncate
```

Seed reports are written under `reports/seed-report-<profile>-<seed>.json` and printed to stdout (profile, seed, row counts, orphan FK check, inventory replica identity).

### M1 — CDC ingestion (Kafka + Debezium)

Seed **before** the first connector start. Do **not** start the transaction simulator during the standard snapshot demo.

```bash
# From the repository root (preferred Make path)
make up-m1                 # postgres-source + kafka + kafka-connect (builds Connect on Java 23)
make wait-m1               # wait for Postgres / Kafka / Connect health; print Connect JVM
make seed-smoke            # deterministic smoke seed (or reuse an existing seed)
make cdc-prereqs           # CDC role + dbz_ecommerce_publication (7 tables only)
make register-connector    # create/update ecommerce-postgres-connector
make verify-snapshot       # op=r on all seven ecommerce.public.* topics
make verify-cdc-ops        # one committed insert/update/delete → Kafka c/u/d

# Equivalent without Make
docker compose up -d --build postgres-source kafka kafka-connect
bash scripts/wait_for_services.sh
uv run ecommerce-seed --profile smoke --seed 42 --truncate
bash scripts/ensure_cdc_prereqs.sh
bash scripts/register_connector.sh
bash scripts/verify_snapshot.sh
bash scripts/verify_cdc_ops.sh
```

One-shot demo (sync → stack → seed → connector → snapshot → live ops):

```bash
make m1-demo
```

Notes:

- Topics: `ecommerce.public.customers|sellers|products|orders|order_items|payments|inventory`.
- Slot `dbz_ecommerce_slot`, publication `dbz_ecommerce_publication`, `plugin.name=pgoutput`, `publication.autocreate.mode=disabled`.
- Host tools use `KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092` and `DEBEZIUM_CONNECT_URL=http://127.0.0.1:8083`.
- Connect image is Eclipse Temurin **23** with Kafka Connect **4.3.1** + Debezium **3.7.1.Final**. The broker uses official `apache/kafka:4.3.1` (image-bundled Temurin 21; Connect is the Java 23 pin required by the matrix — not Java 27).
- Single-broker Kafka is for local development only (replication factor 1).

Stop containers while preserving data: `docker compose down` / `make down`.  
Destructive local reset: `docker compose down --volumes` (removes PostgreSQL and Kafka named volumes, including Connect offsets).

### Planned bootstrap sequence (full platform)

1. Complete M0 + M1 steps above.
2. Start MinIO and the Bronze writer (M2+).
3. Run the transaction simulator and confirm CDC → Bronze manifests.
4. Run PySpark / Airflow for Silver and Gold Iceberg tables.
5. Execute data-quality, reconciliation, and analytical SQL checks.

See `DEPLOYMENT.md` for the broader operational and AWS sequence.

### Planned AWS demonstration sequence

1. Configure an explicit AWS account, region, and named identity/profile.
2. Review and validate the Terraform plan before provisioning.
3. Create private S3 storage, Glue catalog resources, Athena workgroup/results configuration, IAM permissions, and only the resources required by the bounded demonstration.
4. Configure the Bronze writer to upload to S3 using the developer's approved AWS identity; do not embed long-lived credentials in code or containers.
5. Run the on-demand Glue processing job against a deterministic Bronze manifest set.
6. Validate Iceberg metadata in Glue Data Catalog and query the Gold tables with Athena.
7. Capture job logs, query results, row counts, and cost-relevant resource details.
8. Destroy temporary resources and verify cleanup.

AWS acceptance runs are intended to be explicitly triggered, bounded, and cleaned up. Routine local development and CI should not provision paid AWS resources.

## 10. Configuration and security

- Keep non-secret configuration examples in `.env.example`.
- Keep real passwords, API keys, AWS credentials, and encryption keys in ignored local files or an approved secret manager.
- Never commit `.env`, private keys, access tokens, database credentials, or raw secrets.
- Use separate PostgreSQL identities for application writes and Debezium replication.
- Grant AWS access only to the required bucket prefixes, Glue resources, Athena workgroup, and logging resources.
- Keep S3 buckets private and enable account/bucket public-access blocks.
- Use synthetic data only. Do not introduce actual customer records, payment-card data, bank credentials, passwords, or government identifiers.
- Scrub secrets and personal-looking values from logs, screenshots, and portfolio videos.
- Treat full local volume resets and Terraform destruction as destructive operations; verify the target environment before execution.

## 11. Testing strategy

Testing must validate data correctness and recovery semantics, not merely container health.

| Test level | What it verifies |
|---|---|
| Unit | Data generation rules, event identity, serialization, normalization, type conversion, transformations |
| Component | PostgreSQL adapters, Debezium configuration, Bronze batching/manifests, Spark transformations, Airflow task logic |
| Integration | PostgreSQL → Debezium → Kafka → Bronze and Bronze → Silver → Gold |
| End-to-end | A source change is queryable in the expected analytical output |
| Failure injection | Crashes around object writes, manifest writes, offset commits, Iceberg commits, and Airflow retries |
| Replay/idempotency | Repeated input does not create duplicate state, SCD versions, inventory movements, or aggregates |
| Data quality/reconciliation | Counts, keys, nullability, relationships, monetary precision, freshness, and source-to-target checks |
| AWS acceptance | S3 permissions, Glue job execution, Glue catalog registration, and Athena query correctness |
| Performance | Measured throughput, end-to-end lag, batch duration, file sizes, Spark resource usage, and cost |

The complete test cases and proposed commands are specified in `TESTING_STRATEGY.md`. Test and performance claims must be backed by recorded runs; do not publish invented throughput or latency numbers.

## 12. Roadmap

- [x] Product requirements and scope (`PRD.md`)
- [x] System architecture (`ARCHITECTURE.md`)
- [x] Source and analytical database design (`DATABASE_DESIGN.md`)
- [x] CDC and Bronze ingestion specification (`INGESTION_PIPELINE.md`)
- [x] PySpark and Iceberg processing specification (`PROCESSING_PIPELINE.md`)
- [x] Local and AWS deployment specification (`DEPLOYMENT.md`)
- [x] Test strategy and acceptance criteria (`TESTING_STRATEGY.md`)
- [x] Failure recovery runbook (`FAILURE_RECOVERY.md`)
- [x] Implement PostgreSQL migrations and deterministic Faker seed generator (M0)
- [ ] Implement transaction simulator and source-data validation
- [x] Implement Docker Compose Kafka/Connect and Debezium connector setup (M1)
- [ ] Implement Kafka Bronze writer, immutable objects, manifests, and safe offset progression
- [ ] Implement PySpark normalization, Silver merges, SCD Type 2, and Gold models
- [ ] Implement Airflow orchestration and data-quality gates
- [ ] Add integration, replay, and failure-injection tests
- [ ] Add Terraform and run the bounded AWS demonstration
- [ ] Publish measured benchmarks, screenshots, and an end-to-end demo

## 13. Documentation index

| Document | Purpose |
|---|---|
| [`PRD.md`](PRD.md) | Problem, goals, scope, user journeys, requirements, success metrics, and product acceptance criteria |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Component architecture, system boundaries, data flow, deployment modes, and architecture decisions |
| [`DATABASE_DESIGN.md`](DATABASE_DESIGN.md) | PostgreSQL schema, ERD, constraints, CDC event contract, Silver/Gold models, and data quality rules |
| [`INGESTION_PIPELINE.md`](INGESTION_PIPELINE.md) | Seed data, transaction simulation, logical replication, Debezium, Kafka, Bronze writer, manifests, and offset safety |
| [`PROCESSING_PIPELINE.md`](PROCESSING_PIPELINE.md) | Bronze discovery, event normalization, deduplication, PySpark processing, Iceberg, Silver/Gold models, and replay |
| [`DEPLOYMENT.md`](DEPLOYMENT.md) | Docker Compose, environment configuration, AWS hybrid topology, Terraform, security, cost controls, and cleanup |
| [`TESTING_STRATEGY.md`](TESTING_STRATEGY.md) | Test levels, integration scenarios, correctness invariants, failure injection, replay, performance, and AWS acceptance |
| [`FAILURE_RECOVERY.md`](FAILURE_RECOVERY.md) | Incident severity, component recovery procedures, replay/rebuild, retention, and recovery evidence |

## 14. Portfolio demonstration checklist

Before presenting this project to a recruiter or interviewer, collect evidence for the following:

- [ ] Architecture diagram and explanation of component responsibilities.
- [ ] Reproducible local startup from a clean checkout.
- [ ] Seed report with profile, random seed, and actual source row counts.
- [x] Evidence of PostgreSQL insert, update, and delete capture through Debezium.
- [ ] Kafka topic and consumer-lag observations.
- [ ] Bronze object and manifest samples with secrets removed.
- [ ] A traceable source event represented in the Silver table.
- [ ] Customer SCD Type 2 history before and after a profile change.
- [ ] Gold analytical query outputs with metric definitions.
- [ ] A replay test showing idempotent business results.
- [ ] A failure-recovery test with logs and reconciliation evidence.
- [ ] Measured processing duration, throughput, and freshness for the stated test environment.
- [ ] Optional AWS evidence: Glue job run, Glue table metadata, Athena query, and cleanup.
- [ ] Short demonstration video and a concise explanation of trade-offs and known limitations.

## 15. Known limitations and design boundaries

- This is a portfolio engineering project, not a production commerce platform.
- The MVP uses synthetic records and a controlled local workload.
- The local Kafka topology is for development and does not provide broker-level high availability.
- The AWS ingestion path is hybrid for the MVP; a fully hosted streaming topology is future work.
- End-to-end exactly-once delivery is not claimed.
- Multi-table Iceberg updates are not one global transaction; processing must recover from partial table commits.
- Customer history begins from the initial captured snapshot; the system cannot infer attribute changes that occurred before CDC history was collected.
- Any published benchmark must identify machine resources, dataset profile, configuration, and measurement method.

## 16. License

No open-source license has been selected in the project specification yet. Add a `LICENSE` file and update this section before accepting external contributions or publishing the repository for reuse. Until then, do not assume that the contents are available under a permissive open-source license.

---

**Project principle:** Build one reliable, explainable data platform. Prefer correctness, replayability, observability, and measured results over adding tools without a clear purpose.
