# Ingestion Pipeline — Real-Time E-commerce CDC Lakehouse

| Document field | Value |
|---|---|
| Status | Implementation specification — ready for build |
| Version | 1.0 |
| Last updated | 30 November 2026 |
| Parent documents | `PRD.md` v1.1, `ARCHITECTURE.md` v1.0, `DATABASE_DESIGN.md` v1.0 |
| Primary source | PostgreSQL database `ecommerce`, schema `public` |
| CDC technology | Debezium PostgreSQL connector (`pgoutput`) |
| Event transport | Apache Kafka |
| Bronze destination | MinIO locally; Amazon S3 in AWS mode |
| Primary implementation language | Python |

---

## 1. Purpose

This document defines how source data enters the Real-Time E-commerce CDC Lakehouse, from the first synthetic historical load through continuous change capture and durable Bronze storage. It is the implementation reference for the data generator, transaction simulator, PostgreSQL logical replication setup, Debezium connector, Kafka topics, Python Bronze writer, manifests, and ingestion validation.

The document deliberately stops at the Bronze-to-processing handoff. PySpark normalization, Iceberg Silver/Gold merges, SCD Type 2 processing, and analytical modelling are specified in the architecture and database design documents and will be expanded in `PROCESSING_PIPELINE.md`.

The mandatory source-to-Bronze path is:

```text
Python Faker seed generator
          |
          v
PostgreSQL (ecommerce.public)
          |
          | initial snapshot + committed WAL changes
          v
Debezium PostgreSQL connector
          |
          v
Kafka table topics
          |
          v
Python Bronze writer
          |
          | immutable JSONL/GZIP objects + completion manifests
          v
MinIO (local) / Amazon S3 (AWS)
```

**Source-of-truth rule:** all business records and business changes originate in PostgreSQL. The seed generator and transaction simulator write to PostgreSQL only. Neither tool publishes directly to Kafka or writes business records directly to Bronze.

## 2. Scope

### 2.1 In scope

- Create a repeatable synthetic historical dataset with Python Faker.
- Load and validate the baseline source records in PostgreSQL.
- Configure PostgreSQL for logical replication with `pgoutput`.
- Publish only the seven documented business tables.
- Run a Debezium initial snapshot and then continue streaming committed changes from the WAL.
- Simulate realistic inserts, updates, and controlled deletes through SQL transactions.
- Preserve keyed CDC records and transport metadata in Kafka.
- Persist raw Debezium events and Kafka tombstones to MinIO or S3.
- Use per-topic/per-partition batches and completion manifests.
- Commit Kafka consumer offsets only after the corresponding Bronze data and manifest are durable.
- Make manifests discoverable to the downstream processing workflow.
- Validate ingestion completeness, event coverage, and restart/replay behaviour.

### 2.2 Out of scope

- Transforming Bronze data into Silver or Gold Iceberg tables.
- Implementing customer SCD Type 2 merge logic.
- Building a business-facing e-commerce API or application.
- Running a continuously available managed Kafka cluster.
- Using AWS DMS as a second CDC path. Debezium is the sole MVP CDC connector.
- Using a Kafka Connect S3 sink. The MVP uses a small custom Python Bronze writer so offset and manifest behaviour can be demonstrated and tested.
- Guaranteeing an atomic exactly-once transaction across PostgreSQL, Kafka, and object storage.

## 3. Ingestion objectives and guarantees

The ingestion pipeline must:

1. Capture the initial state of all seven source tables.
2. Capture subsequent committed `INSERT`, `UPDATE`, and controlled `DELETE` operations.
3. Retain the original Debezium envelope and Kafka transport coordinates.
4. Preserve per-key ordering within a Kafka topic-partition under a stable partitioning configuration.
5. Avoid silently losing a Kafka record when the writer or object store fails.
6. Allow raw Bronze records to be replayed independently of Kafka while the Bronze history is retained.
7. Make re-delivery detectable through a stable event identity.
8. Expose connector state, replication-slot lag, Kafka consumer lag, object-write status, and ingestion freshness.
9. Keep local setup reproducible and AWS usage bounded and explicitly configured.

### 3.1 Delivery semantics

The system uses **at-least-once delivery**. A record may appear more than once in Bronze if the writer successfully uploads an object and then crashes before committing its Kafka offset. This is expected. The Bronze layer remains an immutable audit/replay layer, and downstream processing deduplicates using the documented `event_id` and source metadata.

The writer prioritizes possible duplicate delivery over silent data loss:

```text
Read Kafka records
      -> serialize batch
      -> upload data object
      -> verify durable object write
      -> upload completion manifest
      -> verify manifest write
      -> commit the next Kafka offsets
```

The object-store writes and Kafka offset commit are not one distributed atomic transaction. No part of the project should claim end-to-end exactly-once delivery.

## 4. Source data strategy

### 4.1 Primary source

PostgreSQL is the only system of record for the synthetic e-commerce business data.

| Setting | MVP decision |
|---|---|
| Database | `ecommerce` |
| Business schema | `public` |
| Source entities | `customers`, `sellers`, `products`, `orders`, `order_items`, `payments`, `inventory` |
| Primary key | `BIGINT GENERATED BY DEFAULT AS IDENTITY` |
| Timestamp handling | `TIMESTAMPTZ`; application timestamps normalized to UTC |
| Baseline currency | `INR` |
| Referential integrity | Enforced by PostgreSQL foreign keys |
| CDC | PostgreSQL logical replication through Debezium and `pgoutput` |

The source schema, column definitions, relationships, constraints, indexes, and business rules are defined in `DATABASE_DESIGN.md`. This document does not redefine those structures.

### 4.2 Initial historical data source

Use **Python Faker plus project-owned generation rules** for the default dataset. It provides repeatability and lets the project create new changes on demand.

An optional Olist dataset may be mapped into the source schema in a later extension. It is not required for the MVP because it is static historical data and does not produce ongoing CDC events by itself. If introduced, provenance and key-mapping rules must be documented, and it must be loaded into PostgreSQL before a coordinated snapshot or rebuild.

### 4.3 Baseline seed profile

The baseline target follows `PRD.md` and `DATABASE_DESIGN.md`:

| Table | Target rows | Dependencies |
|---|---:|---|
| `customers` | 10,000 | None |
| `sellers` | 500 | None |
| `products` | 2,000 | `sellers` |
| `inventory` | 2,000 | `products` |
| `orders` | 25,000 | `customers` |
| `order_items` | 50,000+ | `orders`, `products` |
| `payments` | 30,000+ | `orders` |
| **Total** | **Approximately 119,500+** | Actual counts recorded in the seed report |

The counts are development targets, not a performance claim. The generator also supports:

- `smoke`: small dataset for fast local tests.
- `baseline`: default end-to-end demonstration profile.
- `benchmark`: configurable larger volumes for measured load tests.

Every run records the profile, configured random seed, generator version, start/end timestamps, and actual row counts per table.

### 4.4 Seed dependency order

Load in bounded transactions/batches while retaining all normal constraints and foreign keys:

1. `customers`
2. `sellers`
3. `products`
4. `inventory`
5. `orders`
6. `order_items`
7. `payments`

`inventory` and `orders` may be loaded in either order after their parent records are available. `order_items` and `payments` require their parent orders. Do not disable foreign-key constraints as a default loading shortcut.

### 4.5 Synthetic data and privacy rules

- Use Python Faker and explicit domain-specific generation logic.
- Use reserved email domains such as `example.test`; do not generate real people's email addresses.
- Generate deterministic provider references such as `PAY-<token>`; never store real payment credentials.
- Do not generate card numbers, CVVs, bank credentials, passwords, access tokens, government identifiers, or other sensitive secrets.
- Store email values in lowercase to satisfy source constraints.
- Generate timezone-aware timestamps and persist them in UTC.
- Preserve foreign-key relationships and valid order/payment/inventory states.
- Introduce intentionally invalid records only in isolated quality-test fixtures, never in the normal baseline seed.

## 5. Component responsibilities

| Component | Responsibility | Must not do |
|---|---|---|
| Faker seed generator | Create deterministic historical business rows and insert them into PostgreSQL | Publish directly to Kafka or Bronze |
| PostgreSQL | Enforce source schema, constraints, transactions, and WAL generation | Run analytical transformations |
| Transaction simulator | Execute realistic, committed business SQL transactions against PostgreSQL | Manufacture Debezium messages or publish directly to Kafka |
| Debezium PostgreSQL connector | Snapshot existing rows and capture later committed changes from logical replication | Write curated analytical tables |
| Kafka | Buffer and transport keyed change events by source table | Become the system of record for business entities |
| Python Bronze writer | Consume Kafka records and persist raw payload plus transport metadata | Mutate source records or normalize business entities |
| MinIO / S3 | Durably store immutable Bronze objects and completion manifests | Apply business transformations |
| Airflow | Schedule/trigger ingestion checks and downstream processing handoff | Replace Kafka or Debezium as the event transport |

## 6. End-to-end ingestion flow

### 6.1 Standard initial-load flow

For the first reproducible demonstration, keep the transaction simulator paused until Debezium reports that the initial snapshot is complete.

```mermaid
sequenceDiagram
    autonumber
    participant Dev as Developer
    participant Gen as Faker Seed Generator
    participant PG as PostgreSQL
    participant DBZ as Debezium
    participant K as Kafka
    participant BW as Bronze Writer
    participant Obj as MinIO / S3

    Dev->>PG: Apply schema migrations
    Dev->>Gen: Run baseline seed (fixed seed)
    Gen->>PG: Insert source rows in dependency order
    PG-->>Gen: Commit seed transactions
    Gen-->>Dev: Seed report + row counts
    Dev->>PG: Validate counts and relationships
    Dev->>DBZ: Register/start connector (snapshot=initial)
    DBZ->>PG: Create/use logical replication slot and publication
    DBZ->>PG: Read snapshot rows
    DBZ->>K: Publish snapshot records (op=r)
    K->>BW: Deliver keyed records
    BW->>Obj: Write JSONL/GZIP object
    BW->>Obj: Write completion manifest
    BW->>K: Commit offsets after durable writes
    DBZ-->>Dev: Snapshot completed; connector streaming
    Dev->>PG: Start transaction simulator
    PG-->>DBZ: Committed WAL changes
    DBZ->>K: Publish c/u/d events
    K->>BW: Deliver change records
    BW->>Obj: Append immutable Bronze objects + manifests
    BW->>K: Commit offsets after durable writes
```

### 6.2 Required ordering

1. Start PostgreSQL with logical replication enabled.
2. Apply the versioned source database migrations.
3. Generate the baseline data and load it into PostgreSQL.
4. Validate row counts, primary keys, foreign keys, and business constraints.
5. Create or verify the Debezium publication and replication-slot prerequisites.
6. Register/start the Debezium connector using initial snapshot mode.
7. Wait for snapshot completion and verify snapshot-read events for all seven tables.
8. Confirm the Bronze writer has drained the snapshot records and created valid manifests for the observed snapshot batches.
9. Start the transaction simulator for ongoing source activity.
10. Verify create/update/delete events reach Kafka and Bronze.

Start the Bronze writer and verify its health before registering/starting the Debezium connector. This lets it drain snapshot events as they are produced. If the writer is started later for a controlled test, Kafka must retain the full backlog until the writer catches up.

### 6.3 Restart behaviour

- Restarting PostgreSQL, Kafka, Kafka Connect, or the Bronze writer must preserve the configured Docker volumes and durable offsets/slot state.
- A normal connector restart must reuse the existing replication slot and persisted Kafka Connect offsets.
- Do not casually delete Kafka Connect internal topics, Debezium offsets, or the PostgreSQL replication slot.
- Resetting connector state or recreating a slot is a controlled recovery/rebuild operation. It can require a fresh snapshot and may create repeated logical events with new Kafka coordinates.
- The default local reset procedure is destructive and must be clearly labelled; it should stop services, remove the selected local volumes/slot state, recreate the source database, reseed, and start a new snapshot. Never run it against a shared or production database.

## 7. PostgreSQL logical replication setup

### 7.1 PostgreSQL runtime settings

The PostgreSQL instance must be configured to support logical replication. The local container configuration should include the equivalent of:

```ini
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
```

These are initial local-development values, not universal production sizing. Increase them only when the number of logical consumers or workload requires it. Confirm the effective settings from the running PostgreSQL instance rather than assuming the configuration file was applied.

The Debezium database user needs the privileges required by the selected Debezium/PostgreSQL version to read the source tables and use logical replication. Use a dedicated least-privilege connector account; do not use the PostgreSQL superuser as the permanent application credential.

### 7.2 Publication

The publication contains only the seven MVP source tables:

```sql
CREATE PUBLICATION dbz_ecommerce_publication
FOR TABLE
    public.customers,
    public.sellers,
    public.products,
    public.orders,
    public.order_items,
    public.payments,
    public.inventory
WITH (publish_generated_columns = stored);
```

`publish_generated_columns = stored` is required on PostgreSQL 18 because `public.inventory` uses `REPLICA IDENTITY FULL` and includes the STORED generated column `quantity_available`. Without publishing that column, PostgreSQL rejects inventory `UPDATE`/`DELETE` with *Replica identity must not contain unpublished generated columns*. Existing publications can be fixed with:

```sql
ALTER PUBLICATION dbz_ecommerce_publication
SET (publish_generated_columns = stored);
```

Create the publication manually **or** allow Debezium to create it, according to the connector configuration. Do not do both. The MVP architecture assumes a pre-created publication and a connector configuration that does not attempt to create a conflicting publication.

Airflow metadata, migration bookkeeping, application logs, and other control tables must not be included in the publication. If Airflow shares the same PostgreSQL server for local convenience, it must use a separate database and remain outside the publication.

### 7.3 Replica identity

All seven source tables have primary keys. Use the default replica identity for the MVP except:

```sql
ALTER TABLE public.inventory REPLICA IDENTITY FULL;
```

`inventory` needs before/after values to derive stock movement deltas. `REPLICA IDENTITY FULL` can increase WAL volume, so do not enable it on every table without a documented requirement. Pair FULL with `publish_generated_columns = stored` on the publication so `quantity_available` remains publishable under PostgreSQL 18.

For other tables, do not assume that every update event contains a complete `before` image. With the default replica identity, the before image may contain only the primary key or otherwise be limited by PostgreSQL/Debezium behaviour. Downstream logic must use `after` for current state and only rely on before-image fields when the connector actually provides them.

### 7.4 Replication slot health

The connector's logical replication slot retains WAL until Debezium consumes it. Monitor:

- Slot existence and active status.
- Retained WAL / `restart_lsn` lag.
- Connector state and last successful poll/commit.
- Disk space used by the PostgreSQL volume.

A stopped connector can cause retained WAL to grow. Do not drop a slot solely to reduce disk usage until its ownership and recovery implications have been checked. An abandoned slot should be removed only as part of a documented cleanup or reset procedure.

## 8. Debezium PostgreSQL connector

### 8.1 Connector responsibilities

The connector:

- Performs the initial snapshot of current source rows.
- Continues from the logical replication stream after snapshot completion.
- Publishes table-specific events to Kafka.
- Includes the source key and Debezium envelope/source metadata.
- Retains connector progress in Kafka Connect's internal offset storage and uses the configured PostgreSQL slot/publication.

### 8.2 MVP connector configuration contract

The implementation should supply these settings through a version-controlled JSON template with secrets injected at runtime:

| Setting | MVP value / policy | Reason |
|---|---|---|
| Connector class | PostgreSQL connector for the pinned Debezium release | PostgreSQL WAL capture |
| `database.dbname` | `ecommerce` | Source database |
| `topic.prefix` | `ecommerce` | Produces `ecommerce.public.<table>` topics |
| `schema.include.list` | `public` | Excludes unrelated schemas |
| `table.include.list` | The seven documented `public` tables | Explicit capture boundary |
| `plugin.name` | `pgoutput` | PostgreSQL logical decoding plugin |
| `slot.name` | `dbz_ecommerce_slot` | Persistent logical replication slot |
| `publication.name` | `dbz_ecommerce_publication` | Explicit publication |
| `publication.autocreate.mode` | `disabled` when using the pre-created publication | Avoid conflicting publication creation |
| `snapshot.mode` | `initial` for the first full demonstration | Snapshot existing rows, then stream |
| `tombstones.on.delete` | `true` for the documented tombstone test | Demonstrate delete plus optional Kafka tombstone handling |
| `decimal.handling.mode` | `string` for the MVP JSON pipeline | Keep monetary values exact in Bronze; parse to fixed-precision decimal types downstream |
| JSON converters | JSON without Connect schema wrappers for the MVP, consistently configured on the worker | Simple, inspectable event payloads |

With `decimal.handling.mode=string`, monetary values are strings in the Debezium JSON payload; downstream Spark processing must parse them to explicit fixed-precision decimal types, never binary floating-point. The exact property names supported by the selected Debezium release must be checked against that pinned release before implementation. Store the tested connector JSON in the repository and document the tested Debezium and Kafka Connect versions. Do not copy credentials into the committed connector template.

### 8.3 Kafka Connect internal state

Persist Kafka Connect internal topics and connector configuration/offset state across container restarts. Use compacted internal topics as required by Kafka Connect, separately from the raw CDC topics. Do not reuse CDC topic retention/compaction settings for Connect internal topics.

### 8.4 Connector registration and verification

Connector deployment should be repeatable through a script or Make target. The script should:

1. Wait for PostgreSQL, Kafka, and Kafka Connect health checks.
2. Verify source replication settings and publication.
3. Check whether the connector already exists.
4. Create it when absent, or update its configuration through an explicit update path.
5. Poll connector and task status until running or failed.
6. Report snapshot progress/completion using the connector status and logs/metrics exposed by the pinned release.
7. Fail with useful diagnostics when the connector task is not running.

Do not treat an HTTP success from connector registration as proof that the snapshot completed. Verify the task state and actual records for all seven topics.

## 9. Kafka topic and event contract

### 9.1 Topic names

The MVP uses one topic per source table:

| Source table | Kafka topic | Message key |
|---|---|---|
| `public.customers` | `ecommerce.public.customers` | `customer_id` |
| `public.sellers` | `ecommerce.public.sellers` | `seller_id` |
| `public.products` | `ecommerce.public.products` | `product_id` |
| `public.orders` | `ecommerce.public.orders` | `order_id` |
| `public.order_items` | `ecommerce.public.order_items` | `order_item_id` |
| `public.payments` | `ecommerce.public.payments` | `payment_id` |
| `public.inventory` | `ecommerce.public.inventory` | `inventory_id` |

The Kafka message key is a serialized source primary-key structure. For example, the customer key is conceptually `{"customer_id": 123}`. The exact wire encoding follows the JSON converter configuration.

### 9.2 Topic configuration

- Configure the partition count through environment/configuration and begin with a small fixed local-development count.
- Keep the partition count and key partitioner stable during a demonstration run. Increasing partitions can change which partition receives a key and therefore changes the scope of ordering guarantees.
- Use configurable time-based retention long enough to cover the documented test and recovery window.
- Do not rely on log compaction as the only retention policy for CDC topics; the Bronze layer must preserve the sequence of changes, not just the latest value.
- Configure replication factor to match the local broker count. A single-broker local setup cannot provide broker-level redundancy; state this limitation in the README.
- Create topics explicitly where practical, or verify connector-created topics have the expected settings.

### 9.3 Event operation handling

| Debezium `op` / Kafka value | Meaning | Bronze behaviour |
|---|---|---|
| `r` | Row read during initial snapshot | Preserve as a snapshot event |
| `c` | Insert/create | Preserve original envelope |
| `u` | Update | Preserve before/after where supplied |
| `d` | Delete | Preserve delete envelope and key |
| `null` Kafka value | Tombstone, often emitted after a delete when configured | Store a record with `payload: null`, the Kafka key, and `is_tombstone=true` |

A tombstone is a transport record, not a Debezium envelope. The writer must never attempt to parse a null value as JSON. The preceding `d` event carries the delete operation; the tombstone is retained to demonstrate transport semantics and preserve the raw topic history.

### 9.4 Ordering and transaction boundaries

Kafka preserves record order within a single topic-partition. It does not provide a global order across all seven topics or across different partitions. The primary-key message key keeps changes for the same source entity on a stable partition as long as the partition count and partitioning strategy remain unchanged.

Related source changes, such as an order and its order items, should be committed together in one PostgreSQL transaction where business-appropriate. Debezium may expose transaction metadata depending on connector configuration, but downstream consumers must not assume that records from different topics arrive in a single globally ordered sequence. Cross-entity referential consistency is checked during downstream processing/reconciliation.

### 9.5 JSON envelope preservation

The Bronze writer stores the original Debezium envelope without renaming or dropping fields. A typical non-tombstone record has this conceptual structure (exact optional fields vary by event and Debezium version):

```json
{
  "before": null,
  "after": {
    "customer_id": 123,
    "name": "Synthetic Customer",
    "email": "customer-123@example.test",
    "city": "Hyderabad"
  },
  "source": {
    "db": "ecommerce",
    "schema": "public",
    "table": "customers",
    "lsn": 12345678,
    "txId": 9876
  },
  "op": "c",
  "ts_ms": 1790000000000
}
```

The example is illustrative. Never assume every field is present for every operation. Preserve the raw envelope so later normalizers can handle version-specific or newly added metadata.

## 10. Python transaction simulator

### 10.1 Purpose

After the initial snapshot is verified, the simulator creates realistic business activity against PostgreSQL. It proves that the pipeline captures actual committed database changes rather than synthetic Kafka messages.

### 10.2 Supported scenarios

| Scenario | Source tables | SQL effect | Expected CDC |
|---|---|---|---|
| Customer registration | `customers` | Insert a new customer | `c` |
| Customer profile change | `customers` | Update tracked attributes such as name, email, or city | `u` |
| Product price change | `products` | Update `unit_price` | `u` |
| New order | `orders`, `order_items` | Insert the order and its lines in one transaction | `c` for each affected table |
| Payment outcome | `payments` | Update status and processing timestamp | `u` |
| Order cancellation | `orders` | Set `order_status='cancelled'` and `cancelled_at` consistently | `u` |
| Stock adjustment | `inventory` | Update on-hand/reserved quantities consistently | `u` with before/after image for inventory |
| Controlled delete | A disposable leaf record, such as a test payment | Delete a specifically marked test row | `d`, and possibly a tombstone |

### 10.3 Business rules

- The simulator uses normal SQL transactions and relies on PostgreSQL constraints.
- Use parameterized SQL; do not construct statements by concatenating untrusted values.
- Generate IDs through PostgreSQL identity columns unless a documented deterministic fixture requires explicit IDs.
- Use valid status transitions and consistent timestamps/amounts.
- Insert parent rows before child rows within a transaction.
- Do not hard-delete referenced customers, products, sellers, or orders in normal scenarios because the source foreign keys use `ON DELETE RESTRICT`.
- Use inactive/status fields for normal business deactivation. Reserve hard deletes for controlled CDC tests on disposable leaf records.
- Record a simulator run ID and a list of source entity IDs/operations in a run report, but do not add simulator bookkeeping tables to the CDC publication.
- Keep a configurable event rate and duration. The simulator should support a finite test run and an optional continuous mode.

### 10.4 Proposed command interface

The implementation may expose a command interface similar to the following. These are proposed interfaces, not commands that exist until implemented:

```bash
# Generate a repeatable baseline dataset
python -m app.ingestion.seed --profile baseline --seed 42

# Run a short smoke workload
python -m app.ingestion.simulator --profile smoke --rate 2 --duration 60

# Run a continuous low-volume workload for a local demonstration
python -m app.ingestion.simulator --profile baseline --rate 5 --duration 600
```

The final package/module path and flags must be aligned with the repository structure during implementation. A CLI run must print a summary and return a non-zero exit code on unrecoverable failure.

## 11. Python Bronze writer

### 11.1 Why a custom writer

The MVP uses a small Python Kafka consumer instead of a Kafka Connect S3 sink. This makes the key reliability sequence visible and testable: consume a bounded set of records, write an object, write a manifest, then commit offsets.

The writer performs transport capture only. It must not implement SCD logic, denormalize entities, or alter the Debezium source payload.

### 11.2 Consumer configuration

| Setting | MVP policy |
|---|---|
| Subscription | Explicit allow-list of the seven `ecommerce.public.*` topics |
| Consumer group | Stable configured ID, e.g. `ecommerce-bronze-writer-v1` |
| Automatic offset commit | Disabled |
| Offset reset policy | Explicitly configured; use `earliest` for the first clean demo, then rely on committed group offsets |
| Batch grouping | Group records by topic and partition |
| Payload handling | Preserve original key and value; null values are tombstones |
| Retry | Bounded exponential backoff for transient storage failures; do not commit failed batches |
| Shutdown | Stop polling, flush complete batches, write manifests, then commit only successfully persisted offsets |
| Parallelism | Start with one writer instance for the local MVP; scale only after per-partition commit handling is tested |

Do not change a consumer group's offset-reset policy as a substitute for a documented replay procedure. For replay, use a dedicated replay group or explicitly reset offsets after confirming the consequences.

### 11.3 Batch construction

The writer buffers records by topic and partition. It should flush when the first of the configurable thresholds is reached:

- Maximum record count.
- Maximum uncompressed or buffered byte size.
- Maximum batch age.
- Graceful shutdown.

Starting local-development defaults may be set to approximately 5,000 records, 32 MiB buffered data, or 60 seconds, whichever occurs first. These are tuning defaults, not fixed performance requirements; benchmark and adjust them based on the machine and event profile.

Do not create one object per event. Do not combine multiple topic-partitions into one commit unit unless the implementation can prove safe offset progression independently for every partition. A separate object/manifest per topic-partition batch keeps the commit boundary straightforward.

### 11.4 Bronze record wrapper

Each JSONL line contains a transport wrapper with the unmodified Debezium payload plus Kafka and ingestion metadata:

```json
{
  "payload": {
    "before": null,
    "after": {"customer_id": 123, "name": "Synthetic Customer"},
    "source": {"db": "ecommerce", "schema": "public", "table": "customers"},
    "op": "c",
    "ts_ms": 1790000000000
  },
  "key": {"customer_id": 123},
  "ingestion": {
    "event_id": "<sha256-of-topic-partition-offset>",
    "topic": "ecommerce.public.customers",
    "partition": 0,
    "offset": 42,
    "kafka_timestamp": "2026-11-30T09:00:00Z",
    "ingested_at": "2026-11-30T09:00:02Z",
    "is_tombstone": false,
    "writer_version": "1.0.0"
  }
}
```

For a tombstone, `payload` is `null`, the original Kafka `key` is retained, and `is_tombstone` is `true`. If the key is also absent, preserve that fact and flag the record for investigation; do not invent a business key.

The exact `event_id` contract follows `DATABASE_DESIGN.md`:

```text
event_id = SHA256(topic + "|" + partition + "|" + offset)
```

This ID is stable for redelivery of the same Kafka record. It does not deduplicate a logically equivalent source change that is republished with new Kafka coordinates after a connector reset. Keep the Debezium source LSN, transaction ID, source table, operation, and primary key in the original payload for audit and ordering diagnostics.

### 11.5 Object path layout

Use ingestion date, source, schema, table, and topic partition for storage organization. Do not partition Bronze by customer ID or another high-cardinality business key.

```text
s3://<bucket>/bronze/
  source=postgres/
    schema=public/
      table=customers/
        ingest_date=2026-11-30/
          topic_partition=0/
            batch_<start-offset>_<end-offset>.jsonl.gz
            batch_<start-offset>_<end-offset>.manifest.json
```

Use the same logical path in MinIO, substituting the configured bucket and endpoint. An ingestion-hour directory may be added later if measured volume makes daily directories too large, but keep the path convention consistent across local and AWS modes.

### 11.6 Manifest contract

The manifest is the **completion marker** for a batch. The downstream processor must not treat a data object as ready until its manifest exists and validates.

A manifest contains at least:

| Field | Meaning |
|---|---|
| `manifest_version` | Manifest schema version |
| `batch_id` | Deterministic batch identifier |
| `source` | Source system, database, schema, and table |
| `topic` | Kafka topic |
| `partition` | Kafka partition |
| `first_offset` | First record offset represented by this batch |
| `last_offset` | Last record offset represented by this batch |
| `record_count` | Number of serialized Kafka records, including tombstones |
| `data_object_key` | Exact object-store key for the JSONL/GZIP file |
| `data_size_bytes` | Stored object size |
| `checksum_sha256` | Checksum of the stored data object bytes |
| `min_ingested_at` / `max_ingested_at` | Ingestion timestamp range |
| `writer_version` | Writer release/version |
| `created_at` | Manifest creation time in UTC |

Illustrative manifest:

```json
{
  "manifest_version": 1,
  "batch_id": "ecommerce.public.customers-p0-o0-499-v1",
  "source": {"system": "postgres", "database": "ecommerce", "schema": "public", "table": "customers"},
  "topic": "ecommerce.public.customers",
  "partition": 0,
  "first_offset": 0,
  "last_offset": 499,
  "record_count": 500,
  "data_object_key": "bronze/source=postgres/schema=public/table=customers/ingest_date=2026-11-30/topic_partition=0/batch_0_499.jsonl.gz",
  "data_size_bytes": 123456,
  "checksum_sha256": "<sha256-of-object-bytes>",
  "min_ingested_at": "2026-11-30T09:00:00Z",
  "max_ingested_at": "2026-11-30T09:00:08Z",
  "writer_version": "1.0.0",
  "created_at": "2026-11-30T09:00:09Z"
}
```

The example values are illustrative; the real manifest must be built from the records actually persisted. If a batch contains non-contiguous offsets, preserve the actual offset range and record count; do not infer the number of records from `last_offset - first_offset + 1`.

### 11.7 Write and commit protocol

For each topic-partition batch:

1. Serialize every record, preserving the raw Debezium value and key. Include null-valued tombstones as JSON wrapper records.
2. Compute a deterministic batch ID from topic, partition, offset range, and writer format/version policy.
3. Write a compressed JSONL object to its final immutable key.
4. Confirm the upload completed and validate object size/checksum where supported.
5. Write the manifest only after the data object is durable.
6. Confirm the manifest write succeeded.
7. Commit the next Kafka offset for that partition only after all records up to that committed position have durable manifests.
8. Emit metrics and structured logs for records, offsets, objects, byte counts, duration, and failures.

If the data object exists after a retry, compare its manifest/checksum and treat it as already durable only when the content matches the expected batch. If content differs, fail safely and write to a unique retry/attempt key or require operator investigation; never silently overwrite an immutable object with different bytes.

A crash after uploading the data object but before writing the manifest leaves an uncommitted object that is not processable. It may be an orphan and can be cleaned up by a documented maintenance task after verifying that no valid manifest references it.

A crash after writing the manifest but before committing the Kafka offset can cause the same records to be delivered again. Re-delivery may create a duplicate raw batch if the batch boundaries differ. That is acceptable under at-least-once semantics; downstream Silver processing deduplicates record identities. Keep Bronze objects immutable.

### 11.8 Safe offset progression

Offsets are committed independently for each topic-partition. The writer must not commit past a record whose data object or manifest has failed.

Implementation rules:

- Disable automatic commits.
- Track the highest contiguous processed position for each partition.
- Do not commit a later offset while an earlier consumed record in that partition remains unpersisted.
- Commit the Kafka next-offset value only after the batch manifest is durable.
- If the process restarts, uncommitted records are expected to be re-delivered.
- Use one writer instance initially. If multiple instances are introduced later, partition ownership/rebalancing and in-flight batch completion must be explicitly handled before enabling parallel consumption.

### 11.9 Object immutability and file sizing

- Treat published Bronze data objects and manifests as immutable.
- Use unique keys and checksum validation; do not update an existing data object in place.
- Buffer records and avoid one tiny object per event.
- Keep manifest objects small and one per persisted batch.
- Do not compact or rewrite Bronze raw files as part of routine ingestion. Any future raw compaction must write a new derived prefix and preserve the original event archive.
- Configure lifecycle/retention separately for local and AWS environments; never expire raw Bronze data before the documented recovery/replay window.

## 12. Bronze discovery and downstream handoff

### 12.1 Manifest discovery

The downstream workflow discovers completed batches by listing manifest objects under the Bronze prefix. The manifest—not the existence of a data file alone—is the readiness signal.

The processing workflow uses an object-store control prefix such as:

```text
control/
  processed_batches/
    <batch_id>.json
  failed_batches/
    <batch_id>.json
  ingestion_runs/
    <run_id>.json
```

These control records are operational metadata and are not part of the immutable Bronze payload area.

### 12.2 Pending-batch selection

A batch is eligible for downstream processing when:

1. Its manifest exists and can be parsed.
2. The referenced data object exists.
3. Object size and checksum match the manifest.
4. The batch ID does not have a successful processing marker.
5. The selected source/table and schema are supported by the current processing version.

The downstream workflow should select a bounded set of pending manifests for each run. It should record exactly which manifests were included in the run and use a deterministic `batch_id`/run-input list for safe retries.

### 12.3 Handoff contract

The Bronze-to-processing handoff provides:

- Immutable JSONL/GZIP data objects.
- One validated manifest per persisted topic-partition batch.
- Original Debezium envelope and key.
- Kafka topic, partition, offset, timestamp, and stable `event_id`.
- Original source metadata such as schema, table, LSN, transaction ID, and source timestamp where present.
- A documented tombstone representation.
- A manifest discovery path and separate control markers.

`PROCESSING_PIPELINE.md` will define how the processor normalizes these records, deduplicates event identities, applies per-key ordering, handles cross-topic dependencies, and writes Iceberg Silver/Gold tables.

## 13. Configuration contract

All endpoints, credentials, batch thresholds, topic names, and storage prefixes must be configurable. Example values belong in `.env.example`; real secrets belong in untracked local environment files or an approved secret manager.

| Variable / setting | Purpose | Example policy |
|---|---|---|
| `SOURCE_DB_HOST` / `SOURCE_DB_PORT` | PostgreSQL endpoint | Local Docker service and internal port |
| `SOURCE_DB_NAME` | Source database | `ecommerce` |
| `SOURCE_DB_USER` / `SOURCE_DB_PASSWORD` | Seed/simulator database identity | Separate least-privilege application user |
| `CDC_DB_USER` / `CDC_DB_PASSWORD` | Debezium replication identity | Dedicated connector user; do not reuse superuser |
| `DEBEZIUM_CONNECT_URL` | Kafka Connect REST endpoint | Internal Docker service URL |
| `DEBEZIUM_CONNECTOR_NAME` | Connector identity | Stable configured name |
| `DEBEZIUM_SLOT_NAME` | Replication slot | `dbz_ecommerce_slot` |
| `DEBEZIUM_PUBLICATION_NAME` | Publication | `dbz_ecommerce_publication` |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker list | Internal Docker service URL |
| `KAFKA_TOPIC_PREFIX` | Topic prefix | `ecommerce` |
| `BRONZE_CONSUMER_GROUP` | Writer consumer group | Stable versioned group ID |
| `BRONZE_AUTO_COMMIT` | Offset policy | `false` |
| `BRONZE_BATCH_MAX_RECORDS` | Batch record threshold | Initial local value around `5000` |
| `BRONZE_BATCH_MAX_BYTES` | Batch byte threshold | Initial local value around `33554432` |
| `BRONZE_BATCH_MAX_AGE_SECONDS` | Batch time threshold | Initial local value around `60` |
| `OBJECT_STORE_ENDPOINT` | MinIO endpoint; omit for AWS S3 SDK default endpoint | Environment-specific |
| `OBJECT_STORE_BUCKET` | Bronze bucket | Configured project bucket |
| `OBJECT_STORE_REGION` | AWS region where applicable | Explicit region |
| `BRONZE_PREFIX` | Raw landing prefix | `bronze/` |
| `CONTROL_PREFIX` | Manifest processing state | `control/` |
| `SEED_PROFILE` | Seed volume profile | `smoke`, `baseline`, or `benchmark` |
| `SEED_RANDOM_SEED` | Reproducibility seed | Fixed value for repeatable demo |
| `SIMULATOR_RATE` | Generated transactions per time unit | Configurable low local rate |
| `SIMULATOR_DURATION_SECONDS` | Finite workload duration | Configurable |

Do not store AWS access keys, database passwords, Kafka credentials, or any other secrets in source control, Docker images, logs, or screenshots.

## 14. Local and AWS deployment modes

### 14.1 Local development mode

| Component | Local implementation |
|---|---|
| Source database | PostgreSQL container with a persistent volume |
| Seed generator | Python process/container |
| Transaction simulator | Python process/container |
| CDC | Debezium PostgreSQL connector in Kafka Connect |
| Event transport | Local Kafka broker(s) and persistent volumes |
| Bronze writer | Python consumer process/container |
| Object storage | MinIO with a persistent volume |
| Orchestration | Airflow for downstream processing and ingestion health checks |

The entire local path should run on a developer machine using Docker Compose, subject to available memory and CPU. Health checks and service startup dependencies must ensure PostgreSQL and Kafka are ready before connector registration.

### 14.2 AWS demonstration mode

For the cost-controlled cloud demonstration:

- PostgreSQL, Debezium, Kafka, and the Python Bronze writer may remain in the local Docker environment.
- Configure the writer to upload Bronze objects and manifests directly to a private Amazon S3 bucket.
- Use short-lived AWS credentials or an approved identity mechanism. Never embed credentials in the image or repository.
- Airflow may run locally and invoke the bounded AWS Glue processing job.
- Keep AWS Glue Data Catalog and Athena for the cloud lakehouse demonstration.
- Do not provision always-on MSK, DMS, EMR, or MWAA for the MVP.

A future fully hosted ingestion deployment requires a separate network, IAM, availability, replication-slot, Kafka, and cost design. It is not implied by the current local-to-S3 mode.

## 15. Observability and operational metrics

All ingestion components must write structured logs to stdout/stderr for container collection. Include timestamps in UTC and avoid logging passwords, access tokens, or synthetic personal data beyond what is required to debug a record (prefer IDs and metadata).

### 15.1 Required metrics

| Component | Metrics / signals |
|---|---|
| Seed generator | Rows attempted/inserted per table, duration, profile, random seed, failures |
| PostgreSQL | Database availability, active replication slot, retained WAL/slot lag, disk usage |
| Debezium | Connector/task state, snapshot state, last event/poll time, source LSN progress, error count |
| Kafka | Topic/partition message count, broker health, oldest record age, consumer lag |
| Bronze writer | Records consumed/written, tombstones, batch count, bytes, write duration, checksum failures, retry count, committed offsets |
| Object store | Put failures, missing object/manifest, permission failures, object size |
| End-to-end | Source commit-to-Bronze lag, last successful manifest time, event counts by source table and op |

### 15.2 Correlation fields

Propagate these fields wherever available:

- `ingestion_run_id`
- `seed_run_id` or `simulator_run_id`
- `connector_name`
- `topic`
- `partition`
- `offset`
- `event_id`
- `source_table`
- `source_lsn`
- `batch_id`
- `manifest_key`
- `writer_version`

### 15.3 Operational alerts / failure thresholds

For the local MVP, log and surface warnings when:

- The Debezium connector/task is not running.
- Snapshot completion is not observed within the configured demonstration timeout.
- Replication-slot retained WAL grows beyond a configurable local warning threshold.
- Kafka consumer lag grows continuously or the oldest unconsumed record exceeds the configured threshold.
- The Bronze writer has not created a valid manifest within the expected workload interval.
- Object size/checksum does not match its manifest.
- An offset commit is attempted before the corresponding manifest is confirmed durable.

Thresholds must be configurable and reported as project monitoring settings, not production SLAs.

## 16. Failure handling and recovery

| Failure | Expected behaviour | Recovery procedure |
|---|---|---|
| PostgreSQL unavailable | Seed/simulator fail; connector cannot read new WAL | Restore PostgreSQL, verify source database and replication-slot state, then restart dependent components |
| Seed load interrupted | Partial baseline may remain if committed in batches | Use the documented local reset/reseed path or a resumable seed strategy; do not start the snapshot against an unintended partial baseline |
| Debezium connector fails | No new CDC is published; slot may retain WAL | Inspect connector/task error, PostgreSQL logs, slot state, then restart with persisted offsets/slot |
| Snapshot is incomplete | Do not report initial data capture as complete | Inspect connector status and table-topic events; resume or perform a controlled reset/re-snapshot |
| Kafka broker unavailable | Connector cannot publish; source WAL can accumulate | Restore Kafka, confirm internal topics and CDC topics remain, then monitor connector and slot recovery |
| Bronze writer crashes before object write | Kafka offsets remain uncommitted | Restart writer and consume again |
| Bronze writer crashes after data object but before manifest | Object is an uncommitted orphan; offsets remain uncommitted | Restart writer; redelivered records are persisted again; clean the orphan only after proving no manifest references it |
| Writer crashes after manifest but before offset commit | Records may be re-delivered and appear in another raw batch | Accept duplicate Bronze delivery; Silver deduplication uses `event_id` |
| Object-store permission/network error | Manifest and offset must not be committed | Fix access/network issue; retry the same Kafka range |
| Invalid JSON/event during downstream parsing | Raw record remains preserved in Bronze | Quarantine with manifest/event identity and parsing error in processing layer; do not silently drop |
| Kafka retention expires before Bronze capture | Missing events may no longer be in Kafka | Declare a data gap; reconcile/re-snapshot from PostgreSQL where possible; do not claim silent recovery |
| Replication slot invalidated or deleted | Previous connector position may be unrecoverable | Controlled snapshot/reconciliation and target rebuild; document duplicates and coverage boundary |

### 16.1 Recovery principles

- Never commit offsets for a batch unless the data object and completion manifest are both durable.
- Never delete a replication slot or Kafka topic as an ad hoc fix.
- Keep Bronze immutable; use a new prefix for rebuilt/derived data.
- Record the recovery boundary and affected source tables/offsets.
- Verify recovery with row counts, per-table event counts, and a deterministic source-to-Bronze test case.

## 17. Data quality and ingestion validation

### 17.1 Seed validation

Before starting the initial snapshot:

- Compare actual row counts against the seed-run report.
- Check primary-key uniqueness and nullability.
- Check foreign-key relationships and orphan counts.
- Check monetary values and allowed status values.
- Check timestamp fields are valid and timezone-aware.
- Confirm the synthetic email/reference policy is followed.
- Confirm expected table count and schema version.

### 17.2 Snapshot validation

- Confirm the connector and task are running.
- Confirm snapshot completion using the connector's status/metrics/logs.
- Confirm that all seven topics received snapshot (`op=r`) records for the seeded tables, including empty-table behaviour when applicable.
- Compare snapshot event counts per table to the source counts captured before snapshot.
- Confirm Bronze manifests cover all observed snapshot Kafka offsets.
- Validate sample payload keys and `source.schema` / `source.table` metadata.

Do not assume the sum of offsets equals the row count. Offsets can include control/transaction records or gaps, and per-table topics have independent offsets. Compare event counts from the actual records/manifests.

### 17.3 Ongoing CDC validation

For controlled test transactions:

1. Record the source entity key and operation in the simulator report.
2. Commit the SQL transaction in PostgreSQL.
3. Verify the expected Debezium operation appears in the correct topic.
4. Verify the Kafka key contains the source primary key.
5. Verify the Bronze object has the same topic, partition, and offset as the Kafka record.
6. Verify the manifest references the object and its checksum/record count validates.
7. Verify the Kafka committed offset advances only after the manifest is durable.

### 17.4 Minimum event coverage matrix

| Table | Snapshot `r` | Insert `c` | Update `u` | Controlled delete `d` |
|---|---:|---:|---:|---:|
| `customers` | Required | Required | Required | Test only if policy allows disposable row |
| `sellers` | Required | Required | Required | Test only if no products reference the seller |
| `products` | Required | Required | Required | Test only if no order items/inventory reference the product |
| `orders` | Required | Required | Required | Normally avoid; referenced rows are restricted |
| `order_items` | Required | Required | Required where appropriate | Controlled leaf-row test |
| `payments` | Required | Required | Required | Controlled leaf-row test |
| `inventory` | Required | Required | Required | Controlled leaf-row test only |

The PRD asks for insert, update, and delete coverage across supported entities. Hard deletes on referenced entities may be prevented by the documented foreign keys; a safe test should use disposable fixture data and satisfy those constraints. If a hard delete cannot be demonstrated safely for a particular parent table, document the constraint and demonstrate its CDC delete behaviour in an isolated disposable database fixture rather than weakening the source model.

## 18. Testing strategy

### 18.1 Unit tests

- Seed generator creates deterministic values for a fixed seed/profile.
- Seed dependency ordering produces valid foreign-key relationships.
- Transaction simulator uses parameterized SQL and valid state transitions.
- Event wrapper retains payload, key, topic, partition, offset, timestamp, and tombstone flag.
- `event_id` is deterministic for identical Kafka coordinates.
- Batch IDs and manifests contain the expected source/table/offset details.
- Checksum and record-count calculation is correct.

### 18.2 Integration tests

- Source migrations apply to a clean PostgreSQL database.
- Baseline seed completes and source counts match the report.
- Debezium completes the initial snapshot and emits `r` events.
- Insert/update/delete test transactions produce the expected operation types.
- Kafka keys match source primary keys.
- Bronze writer persists both normal events and tombstones.
- Each data object has a valid completion manifest.
- The writer commits offsets only after manifest durability.
- Local MinIO and AWS S3 use the same logical object-key and manifest contract.

### 18.3 Failure-injection tests

The following are mandatory demonstration tests:

1. Stop the Bronze writer before it uploads a batch; restart and verify the uncommitted Kafka range is consumed.
2. Simulate an object-store failure; verify the writer does not commit the affected offsets.
3. Terminate the writer after the data-object upload but before manifest creation; verify offsets remain uncommitted and the orphan is not discovered as ready.
4. Terminate the writer after manifest creation but before Kafka offset commit; verify replay is safe and downstream event identity can detect duplicates.
5. Restart Debezium with persisted slot/offset state; verify it resumes rather than unexpectedly initiating a new snapshot.
6. Restart Kafka/Connect with persistent volumes; verify internal state and source topics remain available.

### 18.4 Acceptance criteria

The ingestion pipeline is accepted when:

- A clean local environment can load the documented synthetic baseline into PostgreSQL.
- Debezium captures the initial snapshot for all seven business tables.
- The connector continues to capture committed WAL changes after the snapshot.
- The transaction simulator produces verifiable inserts, updates, and controlled deletes.
- Kafka topics and message keys match `DATABASE_DESIGN.md`.
- Bronze contains the original Debezium payload, transport metadata, and tombstone representation.
- Every processable Bronze data object has a valid manifest.
- Kafka offsets are never committed before the corresponding manifest is durable.
- A writer restart produces no silent loss in the tested recovery scenarios; duplicate raw delivery is allowed and documented.
- The manifest discovery path exposes only complete batches to the downstream processor.
- Unit, integration, and mandatory failure-injection tests pass.

## 19. Repository structure

The proposed repository layout is:

```text
real-time-ecommerce-cdc-lakehouse/
├── config/
│   ├── debezium/
│   │   └── postgres-connector.template.json
│   └── kafka/
│       └── topics.yaml
├── infrastructure/
│   ├── docker/
│   │   └── docker-compose.yml
│   └── terraform/
├── database/
│   ├── migrations/
│   └── seed/
├── src/
│   └── ingestion/
│       ├── seed/
│       │   ├── generator.py
│       │   ├── loaders.py
│       │   └── report.py
│       ├── simulator/
│       │   ├── runner.py
│       │   ├── scenarios.py
│       │   └── transactions.py
│       ├── debezium/
│       │   ├── client.py
│       │   └── health.py
│       └── bronze/
│           ├── consumer.py
│           ├── batch.py
│           ├── serializer.py
│           ├── storage.py
│           ├── manifest.py
│           ├── offsets.py
│           └── metrics.py
├── dags/
│   └── ingestion_healthcheck.py
├── tests/
│   ├── unit/
│   ├── integration/
│   └── resilience/
├── scripts/
│   ├── wait_for_services.sh
│   ├── register_connector.sh
│   ├── verify_snapshot.sh
│   └── reset_local_environment.sh
├── docs/
├── .env.example
└── README.md
```

This is a recommended structure. If the repository adopts a different package layout, update the document and CLI examples together rather than maintaining multiple competing conventions.

## 20. Implementation sequence

Build ingestion in small, independently testable increments:

| Phase | Deliverable | Exit criterion |
|---|---|---|
| 1. Source foundation | PostgreSQL service, migrations, health checks | Clean database starts and schema passes tests |
| 2. Synthetic seed | Faker generator, bounded loaders, seed report | Baseline/smoke profiles load reproducibly with valid relationships |
| 3. Logical replication | PostgreSQL settings, publication, connector user/slot | Required replication prerequisites verified |
| 4. Debezium snapshot | Connector config and registration script | Snapshot completes and all seven topics receive snapshot events |
| 5. Transaction simulator | Valid business SQL scenarios | New committed changes produce expected CDC operations |
| 6. Kafka contract | Topic provisioning and key/retention settings | Topics, keys, operations, and tombstones are verified |
| 7. Bronze writer core | Consumer, serializer, MinIO/S3 adapter | Events are persisted with wrappers and valid manifests |
| 8. Offset safety | Manual commits, contiguous offset tracking, retries | Failure injection proves no offset advances before durable manifest |
| 9. Discovery and checks | Manifest listing/validation and run reports | Downstream handoff can select only complete unprocessed batches |
| 10. AWS demonstration | S3 writer configuration and IAM | A bounded test lands verified Bronze files in private S3 |

Do not start with the full end-to-end stack. First make each boundary testable, then integrate the components in this order.

## 21. Operational runbook

### 21.1 First local run

1. Copy `.env.example` to an untracked local `.env` and set required credentials.
2. Start PostgreSQL, Kafka, Kafka Connect, and MinIO with Docker Compose.
3. Wait for all health checks to pass.
4. Apply source database migrations.
5. Run the Faker seed generator using the `smoke` profile first; verify counts and relationships.
6. Run the `baseline` profile after smoke tests pass.
7. Verify `wal_level=logical`, required replication capacity, publication, and connector user permissions.
8. Register/start Debezium and wait for snapshot completion.
9. Start the Bronze writer and verify snapshot manifests in MinIO.
10. Start the transaction simulator and verify new change events/objects.
11. Run ingestion validation and inspect the latest manifest/run report.

### 21.2 Routine restart

- Preserve database, Kafka, Kafka Connect, and MinIO volumes.
- Check service health and connector/task status.
- Reuse the existing Debezium slot, publication, offsets, and Bronze consumer group.
- Restart the writer; allow Kafka to replay any uncommitted range.
- Check for valid manifests and compare the last committed offsets with stored batch ranges.

### 21.3 Full local reset

A full reset destroys local source, broker, connector, and object-store state. It is only for disposable development environments. The reset script must print a clear destructive warning and require an explicit confirmation flag. The sequence is:

1. Stop simulator and writer.
2. Stop/disable the connector and confirm the local environment is disposable.
3. Remove the local source database, Kafka, Connect, and MinIO volumes/state selected for reset.
4. Recreate services and apply migrations.
5. Load a new deterministic seed.
6. Recreate/verify publication and connector configuration.
7. Start a new initial snapshot and repeat validation.

Never run the reset procedure against a shared or production environment.

## 22. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Replication slot retains too much WAL | PostgreSQL disk usage grows | Monitor slot lag and disk; keep connector healthy; document safe slot cleanup |
| Connector configuration changes across Debezium releases | Snapshot or event behaviour changes | Pin versions; validate config against that release; run integration tests on upgrades |
| Kafka topic partition count changes | Same key may map to a different partition and ordering assumptions change | Keep partition count stable during runs; treat changes as a controlled topic migration |
| Bronze writer commits offsets too early | Permanent ingestion gap | Disable auto-commit; write object and manifest first; mandatory failure-injection test |
| Object write succeeds but manifest fails | Orphan object and later replay | Manifest is completion marker; do not process unmanifested objects; clean orphans conservatively |
| Duplicate Bronze records after crash | Duplicate raw events | Preserve deterministic event identity; downstream Silver deduplication and idempotent merges |
| Snapshot overlaps with concurrent writes | Harder-to-explain initial ordering | Keep simulator paused during standard snapshot demo; test concurrent writes separately |
| Small-file explosion | Higher object/listing overhead and slower downstream processing | Batch by topic-partition and use configurable record/byte/time thresholds |
| Source deletes conflict with foreign keys | Test transaction rejected | Use soft deactivation for business lifecycle; controlled deletes only on disposable leaf records |
| Cloud credentials leak | Unauthorized AWS access | Use short-lived credentials/role; exclude `.env`; scope IAM; scrub logs/screenshots |
| Cloud resources create unexpected cost | Project cloud spend becomes expensive | Use local ingestion by default; run bounded AWS tests; tag and clean up resources |

## 23. Related documents and ownership boundaries

| Document | Owns |
|---|---|
| `PRD.md` | Product problem, scope, user journeys, functional requirements, success metrics, and acceptance scenarios |
| `ARCHITECTURE.md` | System components, system boundaries, deployment topologies, architecture decisions, reliability principles, and cross-system flows |
| `DATABASE_DESIGN.md` | Source schema, constraints, entity relationships, CDC table/key contract, canonical event schema, and Silver/Gold data model |
| `INGESTION_PIPELINE.md` | Data generation, source loading, PostgreSQL logical replication, Debezium, Kafka, Bronze writer, manifests, offset safety, and ingestion validation |
| `PROCESSING_PIPELINE.md` | Bronze discovery/normalization, deduplication, ordering, PySpark processing, Iceberg commits, Silver/Gold transformations, and processing recovery |
| `DEPLOYMENT.md` | Container build/deploy instructions, Terraform resources, environment setup, and environment teardown |
| `TESTING_STRATEGY.md` | Test levels, ingestion failure-injection cases, and release gates |
| `FAILURE_RECOVERY.md` | Operational recovery for connector, writer, offset, and retention failures |

---

## Appendix A — Ingestion review checklist

Before calling ingestion complete, verify every item:

- [ ] PostgreSQL source migrations match `DATABASE_DESIGN.md`.
- [ ] Faker seed is deterministic for a fixed seed and reports actual counts.
- [ ] Parent/child relationships and source constraints pass validation.
- [ ] No real customer or payment credentials are present.
- [ ] PostgreSQL logical replication settings are effective.
- [ ] The publication contains exactly the seven intended business tables.
- [ ] Debezium uses `pgoutput`, the configured slot, and the expected publication.
- [ ] Initial snapshot completion is verified, not inferred from connector registration.
- [ ] Snapshot events (`op=r`) are visible for all supported tables.
- [ ] Transaction simulator writes only to PostgreSQL.
- [ ] Inserts, updates, controlled deletes, and tombstones are tested.
- [ ] Kafka keys contain the source table primary key.
- [ ] Topic names match `ecommerce.public.<table_name>`.
- [ ] Bronze writer disables automatic offset commits.
- [ ] Bronze records preserve the raw payload, key, topic, partition, offset, timestamp, and tombstone state.
- [ ] Each data object has a checksum-validated completion manifest.
- [ ] Offsets advance only after the corresponding manifest is durable.
- [ ] Crash/restart failure-injection tests pass.
- [ ] Manifest discovery exposes only complete batches.
- [ ] Local MinIO and AWS S3 follow the same object and manifest contract.
- [ ] Logs and repository contents contain no secrets.
