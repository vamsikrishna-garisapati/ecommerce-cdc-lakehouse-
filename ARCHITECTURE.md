# Architecture — Real-Time E-commerce CDC Lakehouse

| Document field | Value |
|---|---|
| Status | Proposed architecture; implementation decisions resolved for MVP |
| Version | 1.0 |
| Last updated | 30 November 2026 |
| Parent document | `PRD.md` v1.1 |
| Primary cloud | AWS |
| Local development | Docker Compose + MinIO + local Spark |
| Architecture style | CDC-driven, event-based ingestion with a batch/micro-batch lakehouse |

---

## 1. Purpose

This document describes the logical and physical architecture for the Real-Time E-commerce CDC Lakehouse. It translates the requirements in `PRD.md` into components, responsibilities, data flows, deployment topologies, reliability patterns, and implementation decisions.

The design has two operating modes:

1. **Local development mode:** the end-to-end platform runs primarily on a developer machine using Docker Compose, PostgreSQL, Debezium, Kafka, MinIO, Spark, Iceberg, and Airflow.
2. **AWS demonstration mode:** the source and streaming components may continue to run locally, while raw and curated data are stored in AWS S3, Spark processing runs as an AWS Glue job, table metadata is registered in AWS Glue Data Catalog, and results are queried with Athena.

The project deliberately avoids continuously running expensive managed services. The business transformation code should be shared between local Spark and AWS Glue wherever practical.

## 2. Architecture goals and principles

### 2.1 Goals

- Capture committed PostgreSQL changes through logical replication and the write-ahead log (WAL).
- Preserve the original Debezium events in an immutable Bronze landing area.
- Process new raw events incrementally into Apache Iceberg tables.
- Make repeat processing safe through at-least-once delivery, deterministic event identity, deduplication, and idempotent writes.
- Separate source ingestion from analytical transformation and serving.
- Support historical snapshot ingestion and ongoing change events.
- Expose trusted Silver and Gold datasets to SQL users.
- Make failures, lag, freshness, and data quality observable.
- Keep local setup reproducible and cloud usage controllable.

### 2.2 Design principles

1. **PostgreSQL is the source of truth.** Generators write business records to PostgreSQL; they never publish CDC messages directly to Kafka.
2. **Capture committed changes.** Debezium reads PostgreSQL logical changes from the WAL; uncommitted transactions are not presented as committed business changes.
3. **Keep raw data immutable.** Bronze preserves the incoming event and ingestion metadata. Corrections happen in downstream layers.
4. **Assume at-least-once delivery.** The architecture does not claim end-to-end exactly-once processing across PostgreSQL, Kafka, object storage, Spark, and Iceberg.
5. **Make downstream work replayable.** Persisted Bronze events are the recovery and reprocessing boundary.
6. **Use stable entity keys.** Kafka records are keyed by source primary key so events for the same entity are routed to the same partition under a fixed topic partitioning configuration.
7. **Separate event history from current state.** Bronze retains changes; Silver represents cleaned current-state entities and required history; Gold represents business-oriented analytical outputs.
8. **Keep transformations portable.** Business logic is implemented in PySpark and configured for the selected local or AWS catalog and storage environment.
9. **Prefer simple, inspectable components.** The MVP uses a small Python Bronze writer rather than introducing an additional managed sink service.
10. **Measure rather than claim.** Latency, throughput, scale, and cost are recorded from actual test runs.

## 3. System context

The platform simulates the data platform of an e-commerce company. Its transactional database contains customers, sellers, products, orders, order items, payments, and inventory. Historical data is seeded once; a separate simulator then creates business transactions. CDC events are captured and transformed into analytical datasets without running analytical workloads against the source database.

### 3.1 System context diagram

```mermaid
flowchart LR
    subgraph SourceDomain[Source domain]
        Faker[Python Faker seed generator]
        Simulator[Python transaction simulator]
        PG[(PostgreSQL OLTP)]
        Faker -->|Initial rows| PG
        Simulator -->|Committed SQL transactions| PG
    end

    PG -->|WAL / logical replication| DBZ[Debezium PostgreSQL connector]
    DBZ -->|CDC records| Kafka[(Apache Kafka)]
    Kafka --> Writer[Python Bronze writer]
    Writer -->|Raw event files + manifests| Bronze[(S3 / MinIO Bronze)]

    Bronze --> Spark[PySpark processing]
    Spark --> Silver[(Iceberg Silver)]
    Silver --> Gold[(Iceberg Gold)]
    Gold --> Query[ Athena / local Spark SQL ]

    Airflow[Apache Airflow] -. schedules and monitors .-> Spark
    Airflow -. validates and records runs .-> Quality[Data quality and reconciliation]
    Writer -. health and lag .-> Ops[Logs and operational metrics]
    Spark -. run metrics .-> Ops
```

### 3.2 System boundaries

**Inside the project boundary**

- Synthetic data generation and transaction simulation.
- PostgreSQL source schema and logical replication configuration.
- Debezium connector and Kafka topics.
- Bronze writer, raw event files, and manifests.
- Spark transformations and Iceberg tables.
- Airflow orchestration, data-quality checks, and operational telemetry.
- Local and AWS demonstration infrastructure.

**Outside the project boundary**

- Real customer-facing commerce applications.
- Real payment gateways and card data.
- Production identity systems or customer PII.
- Enterprise-wide BI tooling and multi-region disaster recovery.

## 4. High-level component architecture

| Layer | Component | Responsibility | MVP execution location |
|---|---|---|---|
| Data generation | Python Faker seed generator | Create deterministic, relationally consistent historical rows | Local container |
| Data generation | Python transaction simulator | Execute realistic inserts, updates, and controlled deletes against PostgreSQL | Local container |
| Source | PostgreSQL | System of record for operational entities and transaction commits | Local container |
| CDC | Debezium PostgreSQL connector | Snapshot existing rows and capture later committed WAL changes | Kafka Connect container |
| Event transport | Apache Kafka | Buffer and distribute keyed CDC events | Local container |
| Raw landing | Python Bronze writer | Consume CDC records, preserve event envelopes, write files and manifests | Local container or local process |
| Object storage | MinIO / Amazon S3 | Store immutable Bronze data and Iceberg warehouse files | Local / AWS |
| Processing | Apache Spark / PySpark | Normalize events, deduplicate, apply changes, and build analytical tables | Local Spark / AWS Glue |
| Table format | Apache Iceberg | Provide managed analytical tables with atomic table commits and snapshots | Local / AWS |
| Catalog | Iceberg HadoopCatalog / AWS Glue Data Catalog | Track Iceberg table metadata | Local / AWS |
| Orchestration | Apache Airflow | Schedule and monitor bounded processing and quality workflows | Local container |
| Query | Spark SQL / Athena | Query Silver and Gold tables | Local / AWS |
| Quality | PySpark or Python validation jobs | Validate keys, duplicates, relationships, freshness, and reconciliation | Local / AWS |
| Operations | Structured logs, Airflow UI, CloudWatch | Expose health, failures, lag, and processing metrics | Local / AWS |

## 5. Data source and generation architecture

### 5.1 Source of truth

PostgreSQL is the only operational source of truth in the MVP. It contains the following source entities:

- `customers`
- `sellers`
- `products`
- `orders`
- `order_items`
- `payments`
- `inventory`

The exact columns, constraints, indexes, foreign keys, and table grains are defined in `DATABASE_DESIGN.md`.

### 5.2 Initial historical data

The Python Faker generator creates the initial dataset and loads it into PostgreSQL before the Debezium connector is first started for the initial-snapshot demonstration.

| Source table | Baseline target rows |
|---|---:|
| `customers` | 10,000 |
| `sellers` | 500 |
| `products` | 2,000 |
| `orders` | 25,000 |
| `order_items` | 50,000+ |
| `payments` | 30,000+ |
| `inventory` | 2,000 |
| **Total** | **Approximately 119,500+** |

These are configurable development targets, not production-volume claims. The generator records the configured seed, profile, and actual row counts. It must preserve referential integrity and valid business states.

### 5.3 Ongoing transactional activity

After the initial snapshot has completed and the connector is streaming, the Python transaction simulator performs committed SQL operations against PostgreSQL. Examples include:

- Registering a customer and updating customer attributes.
- Creating an order and its order items.
- Changing payment status.
- Cancelling an order through a status transition.
- Updating inventory quantities.
- Updating product attributes or price.
- Running controlled hard-delete tests against designated records.

The simulator must not write directly to Kafka. Debezium captures the committed database changes from the WAL. Normal business lifecycle events should use status changes or soft-delete attributes; hard deletes are reserved for explicit CDC delete tests where appropriate.

### 5.4 Optional Olist data

The Olist Brazilian E-Commerce dataset may be evaluated as an optional one-time historical source. It is not part of the default MVP and does not generate ongoing changes. If adopted, it must be mapped into the project schema, reviewed for license and privacy suitability, and loaded into PostgreSQL before the relevant snapshot. It must not be mixed with Faker-generated records without documenting provenance and key-mapping rules.

## 6. CDC and Kafka architecture

### 6.1 PostgreSQL logical replication

PostgreSQL logical replication is enabled for the source database. The implementation will:

- Set the required logical WAL configuration (including `wal_level=logical`).
- Configure sufficient replication slots and WAL senders for the local connector.
- Create or allow Debezium to create a publication for the selected source tables.
- Use the `pgoutput` logical decoding plugin for the MVP.
- Persist connector offsets and the PostgreSQL replication slot across container restarts using Docker volumes.
- Exclude unrelated control and Airflow metadata databases from the CDC publication.

The connector's slot and offset state are operationally important. Stopping the connector does not make retained WAL disappear; replication-slot lag must be monitored and abandoned slots must be removed only after confirming they are no longer needed.

### 6.2 Snapshot and streaming sequence

The initial run follows this order:

1. Start PostgreSQL and apply the source schema/migrations.
2. Run the deterministic Faker seed load.
3. Verify row counts and referential integrity.
4. Start/register the Debezium connector with initial snapshot behaviour.
5. Allow Debezium to snapshot the existing source rows and publish snapshot-read events.
6. Verify connector state and snapshot completion.
7. Start or enable the transaction simulator.
8. Debezium continues reading committed changes from the WAL and publishes create, update, and delete events.

For a simple, explainable first demonstration, the transaction simulator remains paused during the initial seed and snapshot. Later tests can deliberately create concurrent writes during snapshot to evaluate the connector's documented snapshot semantics.

On subsequent restarts, persisted Debezium offsets and replication-slot state allow the connector to resume. A connector reset or slot recreation is a controlled recovery operation and may require a fresh snapshot; it is not a routine restart action.

### 6.3 Kafka topic design

The topic naming convention is:

```text
ecommerce.public.<table_name>
```

Example topics:

- `ecommerce.public.customers`
- `ecommerce.public.sellers`
- `ecommerce.public.products`
- `ecommerce.public.orders`
- `ecommerce.public.order_items`
- `ecommerce.public.payments`
- `ecommerce.public.inventory`

**Key strategy:** use the source table's primary key as the Kafka message key. This routes events for the same key to the same partition and preserves their order within that partition, provided the topic's partition count and partitioning strategy remain stable.

**Serialization:** use JSON for the MVP, retaining the Debezium envelope and source metadata. Schema Registry/Avro is a future extension, not an MVP dependency.

**Retention:** use a configurable time-based retention policy in the development environment. Do not enable log compaction as the only retention strategy for the raw CDC topics, because the Bronze history needs to preserve change events rather than only the latest value per key.

**Partition count:** make the count configurable and begin with a small fixed value suitable for local development. Changing the partition count can change key-to-partition mapping; document this as a migration consideration rather than changing it casually during a run.

### 6.4 Debezium event handling

The Bronze writer and Spark normalizer must recognize:

| Debezium operation | Meaning | Downstream handling |
|---|---|---|
| `r` | Snapshot read | Establish initial entity state |
| `c` | Insert/create | Insert or merge entity state |
| `u` | Update | Apply the new state and preserve required history |
| `d` | Delete | Apply the documented deletion/tombstone policy |
| Null Kafka value | Kafka tombstone after a delete, when emitted | Preserve transport metadata and mark as a tombstone; do not parse as a normal Debezium envelope |

The source envelope's `before`, `after`, `source`, `op`, and timestamp fields are preserved in Bronze. The normalization layer extracts the fields required for downstream processing without discarding the raw original payload.

## 7. Bronze storage architecture

### 7.1 Storage choice

- **Local:** MinIO, providing an S3-compatible object store for local development.
- **AWS:** Amazon S3.

MinIO is selected over a full AWS service emulator because the local requirement is object storage compatibility; AWS Glue Data Catalog, Glue jobs, and Athena will be tested in the actual AWS integration environment.

### 7.2 Bronze writer decision

The MVP uses a small Python Kafka consumer as the Bronze writer rather than a Kafka Connect S3 sink. This makes the project's offset-commit sequence, batching, manifest generation, tombstone handling, and replay behaviour explicit and testable.

The writer will:

1. Subscribe to the configured CDC topics with automatic offset commits disabled.
2. Read records in bounded batches, grouped by topic and partition.
3. Preserve the Debezium value, Kafka key, topic, partition, offset, Kafka timestamp, and ingestion timestamp.
4. Write compressed newline-delimited JSON (JSONL/GZIP) objects to object storage.
5. Write a manifest describing the data object, offset range, record count, checksum, and writer metadata.
6. Register or otherwise make the manifest discoverable by the processing workflow.
7. Commit Kafka offsets only after the payload object and manifest are durably written.

If the writer crashes after the object write but before offset commit, Kafka may redeliver the records. The writer and downstream processing must tolerate this. A replay can create repeated raw records; Bronze remains an audit/replay layer, while Silver deduplicates using deterministic event identity.

### 7.3 Event metadata and identity

Each stored record contains two logical parts:

- `payload`: the original Debezium envelope (or `null` for a Kafka tombstone).
- `ingestion`: transport and landing metadata added by the Bronze writer.

The ingestion metadata includes at least:

- `event_id`: stable ID derived from Kafka topic, partition, and offset.
- `topic`
- `partition`
- `offset`
- `kafka_timestamp`
- `ingested_at`
- `is_tombstone`
- `writer_version`

The original Debezium `source` metadata is retained in the payload. Where present, the normalizer extracts source database, schema, table, primary key, LSN, transaction ID, source timestamp, snapshot indicator, and operation.

`event_id` identifies a Kafka record and is stable when that same record is redelivered from the same topic-partition-offset. It does not, by itself, deduplicate a source transaction that is republished as a new Kafka record after a connector reset. Source-position metadata is therefore retained for ordering, audit, and connector-reset investigations.

### 7.4 Bronze object layout

Use a path layout that supports incremental discovery without partitioning by high-cardinality business keys:

```text
s3://<bucket>/bronze/
  source=postgres/
    schema=public/
      table=customers/
        ingest_date=YYYY-MM-DD/
          topic_partition=0/
            batch_<start-offset>_<end-offset>.jsonl.gz
            batch_<start-offset>_<end-offset>.manifest.json
```

The same logical path is used in MinIO, with the configured bucket and endpoint. Actual object keys may include an ingestion hour if required by observed volume.

### 7.5 File and offset safety

- Write a complete object before committing the corresponding Kafka offsets.
- Store a manifest with record count, offset range, checksum, and object key.
- Do not write one object per event; buffer by time or record count and rotate files using configurable thresholds.
- Keep batch and manifest identifiers deterministic where possible.
- Treat a crash between object storage and offset commit as a replay scenario, not as an exactly-once transaction.
- Use downstream deduplication and idempotent merges to make repeated delivery safe.
- Keep original files immutable; compaction writes new optimized outputs or Iceberg files rather than modifying source event payloads.

A successful object-store write and a Kafka offset commit are not one distributed atomic transaction. The ordering above intentionally prefers possible duplicate delivery over silent data loss.

## 8. Lakehouse and Spark processing architecture

### 8.1 Table layers

| Layer | Purpose | Example tables / contents |
|---|---|---|
| Bronze | Immutable record of what arrived from Kafka | Raw Debezium envelopes, Kafka coordinates, ingestion metadata, manifests |
| Silver | Normalized, typed, deduplicated and queryable entities | `customers_current`, `sellers_current`, `products_current`, `orders_current`, `order_items_current`, `payments_current`, `inventory_current`, plus `customer_history` |
| Gold | Business-facing dimensional and aggregate datasets | `fact_orders`, `fact_order_items`, `fact_payments`, `fact_inventory_movements`, `dim_customer`, `dim_product`, `daily_sales`, `payment_performance` |

Bronze is a storage layer, not a business-corrected copy. Silver and Gold tables can be rebuilt from Bronze when transformation logic changes, provided the retained Bronze history covers the desired rebuild period.

### 8.2 Canonical CDC representation

The first Spark transformation normalizes different Debezium table events into a canonical record shape. The logical fields include:

| Field | Purpose |
|---|---|
| `event_id` | Deterministic Kafka record identity |
| `source_database` | Source database name, when available |
| `source_schema` | Source schema |
| `source_table` | Source table |
| `business_key_json` | Canonical JSON representation of the source primary key |
| `operation` | Snapshot/read, create, update, delete, or tombstone classification |
| `before` | Previous row image, when available |
| `after` | New row image, when available |
| `source_lsn` | PostgreSQL source position, when available |
| `source_tx_id` | Source transaction ID as STRING when available |
| `source_timestamp` | Source event timestamp, when available |
| `topic`, `partition`, `offset` | Kafka delivery coordinates |
| `ingested_at` | Landing timestamp |
| `is_tombstone` | Indicates a null-valued Kafka tombstone |

The canonical representation is an internal processing contract. The raw Bronze payload remains unchanged.

### 8.3 Deduplication and ordering

- First remove repeated deliveries with the same `event_id`.
- Preserve source position and Kafka coordinates through every transformation.
- For a given table key, process changes in the order delivered by its Kafka partition. Use source LSN and transaction metadata as additional ordering/audit fields where available.
- Do not assume a global total order across different Kafka topics or partitions. Cross-table changes from one database transaction may become visible to downstream jobs at slightly different times.
- If a source-position comparison is ambiguous or required metadata is missing, fail or quarantine the affected record rather than silently overwriting a newer target state.

Kafka guarantees order within a partition, not across partitions. The design uses stable primary-key message keys so updates to one entity can be processed in that entity's partition order.

### 8.4 Silver current-state tables

Each entity's Silver current-state table contains one logical row per business key. The Spark job applies snapshot and change events using deterministic upsert/delete logic.

For supported entities, retain operational metadata such as:

- `is_deleted`
- `last_event_id`
- `last_source_lsn` (when available)
- `last_source_timestamp` (when available)
- `processed_at`

The MVP deletion policy is to retain a current-state tombstone (`is_deleted = true`) for deleted entities instead of physically erasing all evidence. Gold models exclude deleted rows where appropriate. The original delete event remains in Bronze.

Use Iceberg format version 2 where row-level `MERGE`/delete semantics are required and supported by the chosen Spark/Iceberg runtime. Configure and test the Spark Iceberg extensions and catalog for the pinned runtime rather than assuming arbitrary runtime compatibility.

### 8.5 Customer SCD Type 2 history

The customer history dimension preserves changes to selected customer attributes. For the MVP, the Type 2 tracked attributes are:

- `name`
- `email`
- `city`

A change to one or more tracked attributes closes the previous current version and inserts a new version. The table includes:

- `customer_id`
- tracked customer attributes
- `valid_from`
- `valid_to`
- `is_current`
- `is_deleted`
- `event_id`
- source-position and processing metadata

Use a documented timestamp precedence rule. Prefer the source event timestamp/position when valid; retain ingestion time for audit. A delete closes the active version and creates or records a deletion state according to the final database model. The same event must not create a second historical version when a batch is replayed.

### 8.6 Gold models

Gold tables are designed around explicit business grains. Proposed MVP outputs:

| Dataset | Proposed grain | Business use |
|---|---|---|
| `fact_orders` | One row per order | Order volume, order status, order value |
| `fact_order_items` | One row per order item | Product/category sales and units |
| `fact_payments` | One row per payment | Payment success/failure and method analysis |
| `fact_inventory_movements` | One row per inventory change event | Stock movement and availability analysis |
| `dim_customer` | One row per customer version | Customer analysis with SCD Type 2 history |
| `dim_product` | One row per product (or version if history is required) | Product and seller analysis |
| `daily_sales` | One row per business date and configured dimensions | Daily revenue and order aggregates |
| `payment_performance` | One row per reporting date and payment status/method | Payment outcome monitoring |

The exact column definitions, surrogate keys, fact grains, and relationship constraints belong in `DATABASE_DESIGN.md`. Gold outputs are derived from Silver, not directly from the live PostgreSQL database.

## 9. Catalog, table format, and query architecture

### 9.1 Local catalog

Use **Iceberg HadoopCatalog** for local development, with table metadata stored in the configured warehouse path. This avoids requiring a separate catalog server for the MVP.

- Local warehouse data is stored in MinIO or a local development path, depending on the Spark/Iceberg filesystem configuration.
- Spark SQL is the primary local query engine.
- The local configuration must be validated with the pinned Spark and Iceberg versions.

### 9.2 AWS catalog

Use **AWS Glue Data Catalog** for the AWS demonstration.

- Iceberg table data and metadata files reside in S3.
- AWS Glue Data Catalog stores table/catalog metadata.
- AWS Glue Spark jobs use the Glue catalog integration to create/update Iceberg tables.
- Athena queries the registered Iceberg tables.

The local HadoopCatalog and AWS Glue Data Catalog are environment-specific catalog implementations. Business transformations and table definitions should remain consistent; only catalog, storage, and runtime configuration should differ.

### 9.3 Query access

- Local: Spark SQL against the local Iceberg catalog.
- AWS: Athena against the Glue-registered Iceberg tables.
- SQL examples are version-controlled under `sql/` and document the intended table grain and expected result.

Athena query-result output is stored in a dedicated S3 prefix/workgroup location, separate from Bronze and Iceberg warehouse data.

## 10. Orchestration architecture

### 10.1 Separation of responsibilities

The CDC path is continuous and independent of Airflow:

- Debezium continuously publishes changes to Kafka.
- The Bronze writer continuously drains Kafka and persists raw files.

Airflow does not manage individual Kafka messages. It schedules bounded processing of Bronze manifests and coordinates validation and publication.

### 10.2 Proposed processing DAG

The default local schedule is configurable and begins at five-minute intervals. Manual triggering is supported for development. The schedule is a starting configuration; end-to-end p95 freshness must be measured against the PRD target of under 15 minutes for the documented workload.

```mermaid
flowchart TD
    A[Discover unprocessed Bronze manifests] --> B[Validate manifest and input files]
    B --> C[Read and normalize CDC events]
    C --> D[Deduplicate and apply source ordering]
    D --> E[Merge Silver current-state tables]
    E --> F[Apply customer SCD Type 2 history]
    F --> G[Build or increment Gold tables]
    G --> H[Run data quality checks]
    H --> I[Run bounded source-target reconciliation]
    I --> J[Publish run metrics and processing marker]

    B -. invalid input .-> X[Quarantine / fail visibly]
    C -. malformed event .-> X
    H -. quality failure .-> Y[Fail DAG; do not mark batch complete]
    I -. reconciliation failure .-> Y
```

### 10.3 DAG task responsibilities

1. **Discover input:** list complete Bronze manifests that do not have a corresponding successful processing marker.
2. **Validate input:** check object existence, checksum, manifest fields, and expected offset ranges.
3. **Normalize:** read raw envelopes and create canonical CDC records.
4. **Deduplicate/order:** remove repeated Kafka deliveries and order per entity key.
5. **Apply Silver:** merge changes into entity current-state tables and customer history.
6. **Build Gold:** update affected facts and aggregates.
7. **Quality checks:** validate required fields, key uniqueness, referential integrity, and business invariants.
8. **Reconcile:** compare source and target counts or deterministic aggregates for a bounded test case/window.
9. **Publish:** record run metrics and write a successful processing marker only after all required tasks pass.

### 10.4 Concurrency and processing state

For the MVP:

- Set Airflow `max_active_runs` to `1` for the main lakehouse DAG to avoid concurrent writes to the same Iceberg tables.
- Use a deterministic `batch_id` derived from the sorted input manifest identifiers.
- Store successful batch markers in a separate object-store control prefix, for example `control/processed_batches/<batch_id>.json`.
- Do not mutate Bronze manifests to mark them processed; Bronze remains immutable.
- Write the processed marker only after Silver, Gold, quality, and reconciliation tasks succeed.
- If a run fails before the marker is written, the batch is eligible for replay. All target writes must therefore be idempotent.

A crash after a successful Iceberg commit but before the processing marker may cause the batch to run again. The repeated run must leave the business result unchanged. This is a required test, not an exactly-once guarantee.

## 11. Local development deployment topology

### 11.1 Local services

The Docker Compose environment should contain the following logical services. Exact image names, resource limits, health checks, and pinned versions belong in `docker-compose.yml` and the implementation configuration.

| Service | Purpose | Persistent state |
|---|---|---|
| `postgres-source` | E-commerce OLTP source and WAL | Source database volume |
| `kafka` | CDC event broker | Kafka data volume |
| `kafka-connect` | Debezium connector runtime | Connector config and offsets; Kafka Connect internal topics/volumes as configured |
| `minio` | S3-compatible object storage | Object-store volume |
| `bronze-writer` | Kafka-to-MinIO consumer | Consumer configuration; Kafka offsets in broker |
| `spark` | Local Spark execution | Application/config files; optional local warehouse volume |
| `airflow` | DAG scheduler, UI, and task orchestration | Airflow metadata database/volume and DAG files |
| `postgres-airflow` | Airflow metadata database, if using a separate service | Airflow database volume |
| `data-generator` | One-shot seed load or manually invoked simulator | No required persistent state beyond PostgreSQL |

The source database and Airflow metadata database must be logically isolated. The Debezium publication includes only the e-commerce source tables. A simpler local setup may use separate databases on one PostgreSQL server, but the source connector must never capture Airflow metadata.

### 11.2 Local topology diagram

```mermaid
flowchart TB
    subgraph Docker[Docker Compose network]
        Gen[Seed generator / transaction simulator]
        PG[(PostgreSQL source)]
        KC[Kafka Connect + Debezium]
        K[(Kafka broker)]
        BW[Python Bronze writer]
        M[(MinIO object store)]
        AF[Airflow scheduler / web UI]
        ADB[(Airflow metadata DB)]
        SP[Spark local execution]

        Gen --> PG
        PG --> KC
        KC --> K
        K --> BW
        BW --> M
        AF --> SP
        M --> SP
        AF --> ADB
    end
    SP -->|Iceberg tables| M
```

### 11.3 Local developer workflow

1. Copy `.env.example` to `.env` and configure local-only values.
2. Start the Compose services and wait for health checks.
3. Apply PostgreSQL migrations.
4. Run the Faker seed generator with a fixed seed/profile.
5. Register/start the Debezium connector and verify snapshot completion.
6. Start the transaction simulator.
7. Verify records and offsets in Kafka and raw objects/manifests in MinIO.
8. Trigger the Airflow DAG.
9. Query Silver and Gold using Spark SQL.
10. Run failure/replay tests and capture evidence.

## 12. AWS demonstration deployment topology

### 12.1 AWS service mapping

| Logical capability | AWS service / approach | Notes |
|---|---|---|
| Raw and curated object storage | Amazon S3 | Separate prefixes for Bronze, Iceberg warehouse, control markers, and Athena results |
| Spark processing | AWS Glue Spark job | Runs the shared PySpark transformations with AWS-specific catalog/storage configuration |
| Catalog | AWS Glue Data Catalog | Registers Iceberg databases and tables |
| SQL analytics | Amazon Athena | Queries Iceberg Silver/Gold tables |
| Operational logs | Amazon CloudWatch Logs | Captures Glue job logs and selected application logs |
| IAM | IAM roles and least-privilege policies | Grants only required S3, Glue, and logging access |
| Infrastructure provisioning | Terraform | Creates selected S3, Glue, IAM, log, and Athena resources |

For the low-cost portfolio demonstration, PostgreSQL, Debezium, Kafka, and the Bronze writer may remain in the local Docker environment. The writer can be configured to land Bronze data directly in an AWS S3 bucket. Airflow can run locally and invoke the AWS Glue job using a configured AWS identity. This proves the AWS lakehouse integration without requiring a permanently running MSK cluster, DMS replication task, or MWAA environment.

A later deployment may move ingestion components into AWS, but that is not required for the MVP and should be justified by a separate cost and operational design.

### 12.2 AWS topology diagram

```mermaid
flowchart LR
    subgraph Local[Developer machine / local Docker]
        PG[(PostgreSQL)] --> DBZ[Debezium]
        DBZ --> K[(Kafka)]
        K --> BW[Bronze writer]
        AF[Airflow] -. invokes .-> GlueJob
    end

    BW -->|AWS credentials / short-lived identity| S3B[(Amazon S3 Bronze)]

    subgraph AWS[AWS account]
        S3B --> GlueJob[AWS Glue Spark job]
        GlueJob --> S3W[(S3 Iceberg warehouse)]
        GlueCat[AWS Glue Data Catalog] <--> GlueJob
        S3W --> Athena[Amazon Athena]
        GlueCat --> Athena
        Athena --> Results[(S3 query results)]
        GlueJob --> CW[CloudWatch Logs]
    end
```

### 12.3 AWS security and cost posture

- Keep S3 Block Public Access enabled.
- Use IAM roles or short-lived credentials; do not hard-code access keys in code or commit them to Git.
- Scope permissions to the project bucket/prefixes and required Glue catalog resources.
- Encrypt S3 objects using the account's approved encryption configuration.
- Do not expose PostgreSQL, Kafka, Kafka Connect, Airflow, or MinIO administration interfaces publicly.
- Use a dedicated Athena workgroup and query-results prefix.
- Add resource tags and a documented cleanup procedure.
- Run Glue jobs only for bounded demonstrations and destroy temporary resources when not needed.
- Do not create always-on MSK, EMR, NAT Gateway, or MWAA resources for the MVP.
- Record actual AWS spend after test runs; estimates must not be presented as actual charges.

## 13. Configuration and environment separation

Runtime-specific values must be supplied through environment variables or a non-secret configuration file. Do not hard-code endpoints, credentials, bucket names, or catalog identifiers into transformation logic.

Proposed configuration groups:

| Group | Example settings |
|---|---|
| Source database | `SOURCE_DB_HOST`, `SOURCE_DB_NAME`, `SOURCE_DB_USER`, `SOURCE_DB_PASSWORD` |
| Debezium | connector name, slot name, publication name, included tables, snapshot mode |
| Kafka | bootstrap servers, topic prefix, consumer group, batch size, poll interval |
| Bronze storage | endpoint, bucket, region, prefix, access method, file rotation thresholds |
| Spark | master/deployment mode, shuffle settings, application arguments |
| Iceberg | catalog type, catalog name, warehouse URI, table format version |
| Airflow | DAG schedule, retry policy, maximum active runs |
| AWS | region, Glue database, Glue job name, Athena workgroup, result prefix |
| Workload | seed value, dataset profile, transaction rate, run duration |

Use `.env.example` with placeholders only. `.env`, credentials, state files containing secrets, and local data volumes must be excluded from Git.

## 14. Data contracts and schema evolution

The source PostgreSQL schema and Debezium event envelope form the upstream contract. The canonical CDC record forms the contract between Bronze and Spark processing. Silver table schemas form the contract for Gold transformations and analytical consumers.

MVP approach:

- Version the source schema through database migrations.
- Preserve the original event envelope in Bronze.
- Detect schema changes during normalization.
- Allow tested additive changes only when the target mapping and Iceberg evolution are explicitly updated.
- Fail visibly or quarantine unsupported breaking changes; do not silently discard newly required fields or reinterpret existing fields.
- Document field names, types, nullability, keys, and semantics in the data dictionary / database design.

Schema Registry and automated compatibility enforcement are future extensions.

## 15. Reliability, delivery semantics, and recovery

### 15.1 Delivery semantics

The architecture provides at-least-once processing within the documented retention and recovery assumptions:

- PostgreSQL retains WAL needed by its logical replication slot while the connector is behind.
- Kafka buffers events according to topic retention.
- The Bronze writer commits offsets only after the corresponding object and manifest are durable.
- A crash can cause replay, so raw duplicates are possible.
- Spark deduplicates repeated delivery records and performs idempotent target merges.
- An Airflow batch is marked processed only after all required downstream steps succeed.

This is not a single atomic transaction spanning all systems. The design prioritizes recoverability and correctness under replay over an unsupported exactly-once claim.

### 15.2 Failure and recovery matrix

| Failure | Expected behaviour | Recovery action |
|---|---|---|
| PostgreSQL unavailable | No new source transactions commit; connector retries or becomes unhealthy | Restore PostgreSQL and verify connector/slot state |
| Debezium/Connect stopped | WAL accumulates for the replication slot; no new CDC records are published | Restart connector with persisted offsets and slot; inspect lag before resuming |
| Replication slot removed or invalidated | Connector may be unable to resume from its previous position | Treat as a controlled re-snapshot/reconciliation event; document possible duplicate snapshot records |
| Kafka unavailable | Connect cannot publish; connector retries; source WAL may accumulate | Restore broker and monitor connector/slot lag |
| Bronze writer stopped | Kafka retains events within topic retention | Restart the writer; replay is safe through event identity and downstream deduplication |
| Object-store write fails | Corresponding Kafka offsets are not committed | Fix storage permissions/connectivity and allow consumer retry |
| Writer crashes after object write, before offset commit | Previously written events may be delivered again | Accept raw duplicate delivery; downstream deduplicates by event identity |
| Spark job fails before Iceberg commit | Target table remains at its last successful commit for that write | Retry the same batch after correcting the failure |
| Spark job commits but Airflow task/marker fails | Batch may be submitted again | Idempotent merge and deterministic batch identity make rerun safe |
| Glue Catalog unavailable | Table metadata operations or Athena discovery may fail | Retry catalog operations; Bronze objects remain available |
| Quality/reconciliation check fails | Batch is not marked successfully processed | Inspect invalid/quarantined records, correct logic/data, and rerun |
| Kafka retention expires before Bronze capture | Missing events may no longer be recoverable from Kafka | Report a data gap; restore from source snapshot/reconciliation where possible; do not claim silent recovery |

### 15.3 Replay and backfill

- **Transport replay:** restart a consumer from Kafka offsets when the records remain within topic retention.
- **Bronze replay:** select a known set of immutable Bronze manifests and rerun the relevant Spark transformations.
- **Target rebuild:** create a new Iceberg namespace/table set and replay the retained Bronze history, then validate and switch the query/catalog reference when complete.
- **Source re-snapshot:** use only when connector state/slot cannot be recovered or a deliberate full refresh is required. Coordinate the snapshot with Bronze retention and target rebuild to avoid mixing incompatible histories.

## 16. Observability architecture

Every component emits structured logs. Where possible, the following identifiers are propagated across component boundaries:

- `pipeline_run_id`
- `batch_id`
- `event_id`
- `source_table`
- `topic`
- `partition`
- `offset`
- `connector_name`
- `spark_application_id`

### 16.1 Core metrics

| Area | Metrics / signals |
|---|---|
| PostgreSQL / Debezium | Connector state, replication-slot retained WAL/lag, latest source LSN, snapshot status |
| Kafka | Topic message counts, partition health, consumer lag, oldest unconsumed message age |
| Bronze writer | Records read/written, objects created, write failures, replay count, last successful write time |
| Spark | Input/output record counts, job duration, shuffle/spill indicators where available, failed tasks |
| Iceberg | Commit success/failure, table snapshot metadata, file counts and maintenance needs |
| Airflow | DAG state, task duration, retry count, failed task details |
| Data quality | Invalid records, duplicate keys, orphan references, reconciliation differences |
| End-to-end | Source-to-Bronze lag, source-to-queryable freshness, processed events per run |

### 16.2 Logging and monitoring tools

- Local: container logs, structured application logs, Airflow UI, Kafka/Connect health endpoints, and Spark application logs.
- AWS: CloudWatch Logs for Glue and selected application logs; use service metrics where available.
- A dashboarding platform is optional and is not an MVP dependency.

Logs must not contain credentials, access tokens, or real personal/payment data.

## 17. Security and privacy architecture

- All customer, seller, product, order, and payment data is synthetic.
- No card number, authentication secret, or real PII is generated or stored.
- Local secrets are provided through ignored environment files; AWS uses IAM roles or short-lived credentials.
- S3 buckets are private, with public access blocked.
- IAM permissions follow least privilege for required prefixes, Glue resources, and log groups.
- Administrative ports are bound to localhost for local development unless an explicit secure tunnel is used.
- Source and Airflow databases are isolated so CDC does not capture orchestration metadata.
- Sample files committed to Git are small, synthetic, and labelled.

## 18. Testing strategy

| Test level | What it verifies | Example |
|---|---|---|
| Unit | Pure transformation, parsing, identity, and validation logic | Debezium envelope normalization and operation mapping |
| Source integration | PostgreSQL schema, constraints, and generator | Seed rows preserve foreign keys and valid states |
| CDC integration | PostgreSQL WAL to Kafka | Insert/update/delete/snapshot events appear with keys and metadata |
| Bronze integration | Kafka to MinIO/S3 | Objects/manifests are written before offsets are committed |
| Processing integration | Bronze to Iceberg | Replaying the same manifest does not change final business state |
| SCD Type 2 | Historical dimension behaviour | Customer attribute change closes old version and adds one current version |
| Orchestration | Airflow dependency and retry behaviour | Failed quality task prevents processed marker creation |
| Failure recovery | Restart and replay safety | Writer crash after object write causes safe repeated delivery |
| AWS integration | Glue Catalog, Glue job, and Athena | Cloud job writes an Iceberg table queryable by Athena |
| Benchmark | Measured workload and freshness | Run the documented seed/change profile and record counts, latency, and environment |

Do not use unmeasured benchmark numbers in the README or resume. Every published result must state the dataset size, workload profile, machine/runtime, and whether execution was local or in AWS.

## 19. Resolved architecture decisions

The following decisions resolve the open items listed in `PRD.md` §20 for the MVP.

| Decision | MVP choice | Rationale / trade-off |
|---|---|---|
| Local object storage | MinIO | Provides an S3-compatible local landing zone without requiring a full AWS emulator |
| AWS object storage | Amazon S3 | Actual target for the cloud demonstration |
| Bronze writer | Custom Python Kafka consumer | Makes batching, tombstone handling, manifests, offset commits, and replay explicit and testable |
| Bronze format | Compressed JSONL preserving the Debezium envelope | Simple to inspect and replay; conversion to columnar formats can happen downstream |
| Local Iceberg catalog | HadoopCatalog | Avoids a separate catalog service for local development |
| AWS Iceberg catalog | Glue Data Catalog | Integrates with AWS Glue jobs and Athena |
| Local processing | Apache Spark in local/container execution mode | Fast, inexpensive development and repeatable tests |
| AWS processing | AWS Glue Spark job | Demonstrates managed cloud processing while reusing PySpark logic |
| Kafka message key | Source primary key | Preserves per-entity partition ordering under a stable partitioning setup |
| Event delivery | At least once | Avoids claiming unsupported cross-system exactly-once semantics |
| Event delivery identity | Hash of Kafka topic, partition, and offset | Stable for redelivery of the same Kafka record; source metadata is retained separately |
| Silver deletion policy | Retain `is_deleted` tombstones in current-state tables | Preserves deletion evidence and simplifies audit/reconciliation |
| Customer SCD Type 2 attributes | `name`, `email`, and `city` | Demonstrates attribute history without versioning every operational metadata field |
| Processing trigger | Configurable five-minute Airflow schedule by default, plus manual trigger | Supports the PRD freshness target while remaining easy to demonstrate |
| Processing state | Immutable Bronze manifests plus successful markers under a separate `control/` prefix | Avoids mutating raw manifests and keeps MVP state management simple |
| AWS orchestration | Local Airflow invokes bounded AWS Glue jobs | Avoids a continuously running MWAA environment for a portfolio demonstration |

## 20. Operational runbook outline

Detailed procedures belong in `FAILURE_RECOVERY.md`, but the architecture requires the following operational actions to be documented:

1. Start/stop local services in dependency order.
2. Check PostgreSQL health, logical replication settings, publication, and replication slot.
3. Check Debezium connector state and snapshot/streaming status.
4. Inspect Kafka topics, keys, offsets, and consumer lag.
5. Check Bronze object and manifest existence, checksums, and offset ranges.
6. Identify unprocessed Bronze manifests and the associated Airflow batch.
7. Inspect Spark and Iceberg commit failures.
8. Check Glue Catalog visibility and Athena query results in AWS mode.
9. Replay a bounded Bronze batch safely.
10. Reset a connector or rebuild a target only through a documented, controlled procedure.
11. Stop AWS jobs and destroy temporary Terraform-managed resources after the demonstration.

## 21. Repository mapping

The implementation repository should keep the following concerns separated. Names may evolve, but the logical boundaries should remain.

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
├── infrastructure/
│   └── terraform/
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
├── monitoring/
└── .github/
    └── workflows/
```

Python packaging uses **uv** (`pyproject.toml` + `uv.lock`).

## 22. Pinned version matrix and remaining implementation details

### 22.1 Version matrix (MVP)

Pin and test these versions together. Do not use floating `latest` image tags.

| Component | Pin | Notes |
|---|---|---|
| Python | 3.13 | Managed with **uv** |
| Package manager | uv | `pyproject.toml` + `uv.lock` |
| PostgreSQL | 18.7 | Default; PostgreSQL 19 optional after Debezium smoke |
| Kafka / Kafka Connect | 4.3.1 | Matches Debezium 3.7.1 test build |
| Debezium | 3.7.1.Final | PostgreSQL connector, `pgoutput` |
| Java (host tooling) | 27 | Latest GA for host tools |
| Java (Kafka broker + Connect images) | 23 | Newest JDK documented for Kafka Connect/Server |
| Java (AWS Glue) | 17 | Platform-managed Corretto 17 |
| Spark (local) | 4.1.1 | Align with Glue 6.0 |
| Iceberg | 1.11.0 | Native on Glue 6.0; Spark 4.1 runtime jar |
| AWS Glue | 6.0 | Spark 4.1.1 + Iceberg 1.11.0 + Python 3.13 |
| Airflow | 3.4.0 | Install with uv + official constraints |
| MinIO | RELEASE digest pinned in Compose | S3-compatible local storage |

### 22.2 Still finalized in code/config during implementation

- Exact Debezium connector properties and publication/replication-slot naming.
- Kafka broker mode and internal topic configuration for the selected Kafka image.
- MinIO bucket names, local credentials, and object lifecycle settings.
- Bronze writer batch thresholds, retry/backoff policy, and object checksum algorithm.
- Spark resource settings, Iceberg extensions, file-size targets, and compaction strategy.
- AWS Glue job parameters, IAM policy details, Glue database names, and Athena workgroup configuration.

## 23. Architecture acceptance checklist

- [ ] PostgreSQL is the sole system of record for generated business data.
- [ ] Faker seed data is loaded before the initial Debezium snapshot.
- [ ] The transaction simulator writes SQL transactions only to PostgreSQL.
- [ ] Debezium captures snapshot, insert, update, and delete events from the WAL.
- [ ] Kafka topics are keyed by source primary key and topic names are documented.
- [ ] The Bronze writer preserves raw envelopes, tombstones, Kafka coordinates, and ingestion metadata.
- [ ] Kafka offsets are committed only after payload and manifest writes are durable.
- [ ] The design explicitly tolerates duplicate delivery and does not claim global exactly-once semantics.
- [ ] MinIO is used locally and S3 is used for the AWS demonstration.
- [ ] Spark transformations are portable across local Spark and AWS Glue configuration.
- [ ] Local HadoopCatalog and AWS Glue Data Catalog are configured and tested in their respective environments.
- [ ] Silver current-state tables deduplicate and apply changes in a documented per-key order.
- [ ] Customer SCD Type 2 history is deterministic and replay-safe.
- [ ] Gold tables have documented grains and business definitions.
- [ ] Airflow processes bounded Bronze manifests and writes success markers only after validation.
- [ ] Failure and replay scenarios are tested and documented.
- [ ] Cloud permissions are least-privilege and no administrative service is publicly exposed.
- [ ] AWS resources are temporary, tagged, measurable, and covered by cleanup instructions.

---

## Appendix A — Portfolio demonstration narrative

A reviewer should be able to follow this sequence:

1. Show the PostgreSQL source tables and the synthetic seed-load report.
2. Show Debezium's initial snapshot and transition to streaming.
3. Insert or update an order/customer through the transaction simulator.
4. Show the corresponding keyed Kafka event and its source metadata.
5. Show the raw event and manifest in MinIO or S3.
6. Trigger the Airflow DAG and show the Spark/Iceberg commit.
7. Query the changed Silver entity and a related Gold metric.
8. Repeat an input batch or deliberately interrupt the Bronze writer to demonstrate safe replay.
9. Show data quality and reconciliation results.
10. In AWS mode, show the Glue Catalog table and run an Athena query.

The project should be described as a portfolio-scale implementation. Claims about throughput, latency, reliability, and scale must be backed by recorded test results and the precise environment used.
