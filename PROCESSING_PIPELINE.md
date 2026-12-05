# Processing Pipeline — Real-Time E-commerce CDC Lakehouse

**Document version:** 1.0  
**Status:** Implementation specification  
**Last updated:** 2026-11-30  
**Primary references:** `PRD.md`, `ARCHITECTURE.md`, `DATABASE_DESIGN.md`, `INGESTION_PIPELINE.md`

---

## 1. Purpose

This document specifies how immutable Bronze CDC records become typed, deduplicated, queryable Silver Iceberg tables and business-facing Gold datasets.

It is the implementation contract for the Spark processing layer. It defines:

- Bronze manifest discovery and validation.
- Debezium envelope normalization and PostgreSQL-to-Spark type conversion.
- Duplicate detection, per-entity ordering, and safe replay.
- Silver current-state merges and logical delete handling.
- Customer Slowly Changing Dimension Type 2 (SCD Type 2) history.
- Inventory movement derivation from CDC before/after images.
- Gold facts, dimensions, aggregates, and reconciliation.
- Iceberg commits, processing checkpoints, recovery, and table maintenance.
- Data quality, testing, monitoring, and acceptance criteria.

The pipeline follows **at-least-once delivery with deterministic event identities, idempotent transformations, and replayable inputs**. It does not claim a distributed exactly-once transaction across Kafka, object storage, Spark, and multiple Iceberg tables.

## 2. Processing goals and principles

### 2.1 Goals

1. Convert all seven PostgreSQL source tables into dependable analytical datasets.
2. Preserve the original event history in Bronze while making Silver safe for querying.
3. Apply every relevant CDC event exactly once in its logical effect, even when the same transport record is replayed.
4. Retain the latest row state without physically deleting source entities from Silver.
5. Preserve customer attribute history using SCD Type 2.
6. Derive auditable inventory movements from source before/after images.
7. Build business-facing Gold facts and aggregates with documented grain and metric definitions.
8. Support both local development (MinIO + Spark + Iceberg HadoopCatalog) and a bounded AWS demonstration (S3 + AWS Glue Data Catalog + Athena).
9. Make processing deterministic, testable, observable, and recoverable from immutable Bronze data.

### 2.2 Design principles

- **Bronze is immutable:** Spark never rewrites or deletes raw ingestion objects.
- **Manifest is the readiness signal:** a data object is not eligible until its manifest and checksum validate.
- **Explicit schemas:** do not infer production schemas from arbitrary JSON samples at runtime.
- **Event history before compaction:** preserve all customer-history and inventory-affecting events; do not reduce every key to only its latest event.
- **Idempotent writes:** use stable business keys, `event_id`, deterministic SCD version keys, ordering metadata, and Iceberg `MERGE` operations.
- **No cross-topic ordering assumption:** process source entities independently and reconcile relationships before Gold publication.
- **UTC and decimal correctness:** normalize timestamps to UTC and preserve money as `DECIMAL`, never floating point.
- **Quality gates before publication:** failed critical checks block the relevant batch/run from being marked successful.
- **Bounded processing:** process a deterministic manifest set per run; avoid unbounded object-store scans and unbounded Spark micro-batches.

## 3. Scope

### 3.1 In scope

- Processing all seven source topics: customers, sellers, products, orders, order items, payments, and inventory.
- Debezium snapshot (`r`), create (`c`), update (`u`), delete (`d`), and Kafka tombstone records.
- Bronze JSONL/GZIP objects and completion manifests.
- Silver current-state tables and customer history.
- Gold fact, dimension, and aggregate tables defined in `DATABASE_DESIGN.md`.
- Initial snapshot, ongoing CDC, retry, replay, backfill, and bounded rebuild flows.
- Airflow orchestration and local/AWS execution modes.

### 3.2 Out of scope for the MVP

- A general-purpose multi-tenant transformation platform.
- Arbitrary user-defined transformations or a visual pipeline builder.
- Full event-time stream processing with sub-second SLAs.
- Cross-database distributed transactions or global ordering across all Kafka topics.
- Full reconstruction of customer history before CDC was enabled.
- Machine-learning models, recommendation engines, fraud scoring, or AI features.
- Automatic schema inference and unrestricted destructive schema evolution.

## 4. Inputs, outputs, and table contracts

### 4.1 Processing inputs

The processor consumes only completed Bronze batches produced by the ingestion writer.

| Input | Contract | Use |
|---|---|---|
| Bronze data object | Immutable JSONL/GZIP wrapper records | Raw event input |
| Bronze manifest | One manifest per topic-partition batch | Completeness, offsets, checksum, and batch identity |
| Debezium envelope | Original `before`, `after`, `source`, `op`, and timestamps | Change semantics and audit |
| Kafka metadata | Topic, partition, offset, Kafka timestamp, key | Stable transport identity and per-partition ordering |
| Ingestion metadata | `event_id`, `ingested_at`, writer version, tombstone flag | Deduplication and operational lineage |
| Processing configuration | Table mappings, schema version, catalog, bucket, and batch controls | Reproducible execution |

The exact Bronze wrapper and manifest contract is owned by `INGESTION_PIPELINE.md`. Do not create a second, incompatible event envelope in this document's implementation.

### 4.2 Source table and topic mapping

| PostgreSQL table | Kafka topic | Business key | Silver current-state table |
|---|---|---|---|
| `public.customers` | `ecommerce.public.customers` | `customer_id` | `customers_current` |
| `public.sellers` | `ecommerce.public.sellers` | `seller_id` | `sellers_current` |
| `public.products` | `ecommerce.public.products` | `product_id` | `products_current` |
| `public.orders` | `ecommerce.public.orders` | `order_id` | `orders_current` |
| `public.order_items` | `ecommerce.public.order_items` | `order_item_id` | `order_items_current` |
| `public.payments` | `ecommerce.public.payments` | `payment_id` | `payments_current` |
| `public.inventory` | `ecommerce.public.inventory` | `inventory_id` | `inventory_current` |

### 4.3 Silver and Gold output inventory

**Silver current-state/history tables**

- `customers_current`
- `sellers_current`
- `products_current`
- `orders_current`
- `order_items_current`
- `payments_current`
- `inventory_current`
- `customer_history`

**Gold tables**

- `fact_orders`
- `fact_order_items`
- `fact_payments`
- `fact_inventory_movements`
- `dim_customer`
- `dim_product`
- `daily_sales`
- `payment_performance`

The logical names and business grains are defined in `DATABASE_DESIGN.md`. Catalog and namespace names are environment configuration, not hard-coded into transformation logic.

## 5. High-level processing architecture

```mermaid
flowchart TD
    A[Bronze data objects] --> B[Manifest discovery]
    C[Bronze manifests] --> B
    B --> D[Validate object, checksum, schema and batch]
    D --> E[Read JSONL/GZIP with explicit wrapper schema]
    E --> F[Normalize Debezium envelopes]
    F --> G[Validate operations and source table]
    G --> H[Deduplicate event_id]
    H --> I[Order events per source key]
    I --> J1[Merge Silver current-state tables]
    I --> J2[Apply customer SCD Type 2]
    I --> J3[Derive inventory movements]
    J1 --> K[Silver quality gates]
    J2 --> K
    J3 --> K
    K --> L[Build/update Gold facts and dimensions]
    L --> M[Recompute affected aggregate groups]
    M --> N[Gold quality and reconciliation]
    N --> O[Write processing success marker]
    O --> P[Publish run metrics]
```

### 5.1 Component responsibilities

| Component | Responsibility | Must not do |
|---|---|---|
| Airflow DAG | Discover and select manifests; schedule bounded processing; manage retries and run status | Implement row-level transformations inside Python DAG code |
| Manifest reader | Parse manifest and identify referenced data object | Treat an unmanifested object as complete |
| Bronze validator | Verify object existence, size, checksum, source/table mapping, and supported manifest version | Modify Bronze objects |
| Spark normalizer | Parse wrappers and Debezium envelopes into typed canonical records | Drop raw fields from Bronze |
| Event deduplicator | Remove repeated `event_id` within the selected input and enforce deterministic handling of replays | Treat new Kafka coordinates as the same event without evidence |
| Silver writers | Merge latest row state and history/movement records | Physically delete Silver rows for CDC deletes |
| Gold builders | Build dimensional facts and aggregates from Silver | Assume ordering across Kafka topics |
| Quality layer | Execute critical assertions and publish results | Silently discard invalid records |
| Control writer | Write run/batch markers after successful commits | Mark a run successful before all required outputs and checks complete |

### 5.2 Execution modes

| Mode | Runtime | Storage/catalog | Intended use |
|---|---|---|---|
| Local | Spark in Docker/local environment | MinIO + Iceberg HadoopCatalog | Development, tests, repeatable demo |
| AWS demonstration | AWS Glue Spark job or compatible managed Spark runtime | S3 + AWS Glue Data Catalog | Bounded cloud demonstration and Athena queries |

The transformation modules, schemas, and table contracts must be shared between modes. Only configuration and runtime adapters should differ.

## 6. Manifest discovery and processing control

### 6.1 Manifest discovery

The processing workflow discovers manifests under the configured Bronze prefix. It must not scan or read every raw object on every run.

A manifest is eligible only when:

1. The manifest JSON parses and its `manifest_version` is supported.
2. Its `batch_id` is present and conforms to the ingestion identity contract.
3. The referenced data object exists.
4. Stored byte size matches `data_size_bytes`.
5. SHA-256 checksum matches `checksum_sha256`.
6. Topic, table, source, and partition match the configured allowlist.
7. `record_count` is non-negative and the data file can be decoded.
8. The batch is not already marked successful for the same processing contract version.

The manifest is the completion marker. An object without a valid manifest is an orphan or incomplete upload and must not be processed.

### 6.2 Deterministic batch selection

Each Airflow processing run must persist the exact list of manifest URIs and manifest checksums selected at run start. Use this immutable input list for retries.

Selection rules:

- Select a bounded number of pending manifests or a bounded total input size per run.
- Preserve table/topic and partition identity.
- Avoid selecting two concurrent runs that mutate the same Silver/Gold table set unless table commits and control state are explicitly serialized.
- Prefer processing all initial snapshot manifests for the seven source tables before the first Gold publication.
- Do not require all future CDC manifests to be drained before each run; process a bounded incremental set.
- Keep the selected manifest list as run metadata so a failed run can be resumed with identical inputs.

### 6.3 Control-state lifecycle

Use a control prefix or durable control store separate from Bronze data and Iceberg table data. The logical states are:

```text
DISCOVERED
  -> CLAIMED
  -> VALIDATED
  -> TRANSFORMED
  -> SILVER_COMMITTED
  -> GOLD_COMMITTED
  -> QUALITY_PASSED
  -> SUCCEEDED
```

A failed run records `FAILED` plus a failure category and retry information. A process may resume from the last verified stage, but it must re-check table snapshots/commit state before skipping writes.

Recommended control layout:

```text
control/
  processing_runs/<run_id>.json
  processing_inputs/<run_id>.json
  processed_batches/<batch_id>/<processing_contract_version>.json
  failed_batches/<batch_id>/<processing_contract_version>.json
  quarantine/<run_id>/<topic>/<reason>/...
  quality_results/<run_id>.json
```

Control markers are not source data and are not part of Bronze. Their writes must be idempotent and versioned.

### 6.4 Concurrency and leases

For the MVP, allow one active processing writer per environment/catalog for the same Silver/Gold table set. A second Airflow run must wait or fail fast rather than racing an Iceberg `MERGE` against the same target table.

A run claim should include `run_id`, owner, start time, lease expiry, and processing-contract version. Expired leases may be reclaimed only after checking that the previous Spark job is no longer active and inspecting recent Iceberg commits.

## 7. Bronze parsing and canonical event normalization

### 7.1 Read the transport wrapper

Read the JSONL/GZIP object with an explicit wrapper schema. The wrapper contains:

- `payload`: raw Debezium envelope or null for a Kafka tombstone.
- `key`: serialized source primary-key structure where available.
- `ingestion.event_id`.
- `ingestion.topic`, `partition`, `offset`, `kafka_timestamp`, `ingested_at`, `is_tombstone`, and `writer_version`.

The raw wrapper must remain available in Bronze. Spark may create normalized DataFrames, but it must not rewrite the source object.

### 7.2 Canonical processing record

Normalize each supported record into a canonical internal record with at least these columns:

| Field | Type | Description |
|---|---|---|
| `event_id` | STRING | SHA-256 of `topic|partition|offset` from ingestion contract |
| `source_system` | STRING | `postgres` for the MVP |
| `source_database` | STRING | Source database name |
| `source_schema` | STRING | Source schema, normally `public` |
| `source_table` | STRING | One of the seven published tables |
| `business_key_json` | STRING | Canonical JSON representation of source primary key |
| `op` | STRING | `r`, `c`, `u`, `d`, or `tombstone` |
| `before_json` | STRING / NULL | Original before image when present |
| `after_json` | STRING / NULL | Original after image when present |
| `source_lsn` | STRING / NULL | Source WAL position, retained as string to avoid precision/format loss |
| `source_tx_id` | STRING / NULL | Source transaction identifier when supplied |
| `source_event_timestamp` | TIMESTAMP / NULL | Debezium source/event timestamp normalized to UTC |
| `debezium_ts_ms` | BIGINT / NULL | Original Debezium event timestamp in epoch milliseconds |
| `topic` | STRING | Kafka topic |
| `partition` | INT | Kafka partition |
| `offset` | BIGINT | Kafka offset |
| `kafka_timestamp` | TIMESTAMP / NULL | Kafka record timestamp in UTC |
| `ingested_at` | TIMESTAMP | Bronze ingestion timestamp in UTC |
| `manifest_id` | STRING | Batch/manifest identifier |
| `is_tombstone` | BOOLEAN | True for null-valued Kafka tombstone |
| `normalizer_version` | STRING | Canonical schema/normalizer version |

This canonical representation is an internal processing contract. The MVP does not require a permanent generic `cdc_events` Silver table; Bronze remains the raw audit source.

### 7.3 Operation handling

| Input | Interpretation | Processing action |
|---|---|---|
| Snapshot `r` | Row present during initial snapshot | Treat `after` as the initial current-state row; initialize baseline history where applicable |
| Create `c` | New source row | Upsert `after` image |
| Update `u` | Existing source row changed | Apply `after` image; use `before` for derived changes such as inventory movements |
| Delete `d` | Source row deleted | Derive key from Debezium key or `before`; set Silver tombstone; retain raw event |
| Kafka tombstone | Null transport value following delete | Preserve in Bronze/audit; do not apply as a second business delete |

For a delete, the source business key should be read from the Kafka key first, with `before` as a validated fallback. If the key cannot be recovered, quarantine the record. A tombstone without a preceding/associated delete is transport evidence only and must not create a new Silver row.

### 7.4 Explicit type conversion

Use the source schema in `DATABASE_DESIGN.md` as the authoritative mapping.

| PostgreSQL source type | Spark / Iceberg type | Rule |
|---|---|---|
| `BIGINT` | `LongType` / `BIGINT` | Preserve full integer precision |
| `INTEGER` | `IntegerType` / `INT` | Preserve whole number |
| `VARCHAR`, `CHAR`, `TEXT` | `StringType` / `STRING` | Apply documented trim/case rules only; do not silently alter names |
| `NUMERIC(p,s)` | `DecimalType(p,s)` / `DECIMAL(p,s)` | Never cast currency/amounts to float or double |
| `BOOLEAN` | `BooleanType` / `BOOLEAN` | Strict parse |
| `TIMESTAMPTZ` | `TimestampType` / `TIMESTAMP` | Set Spark session timezone to UTC and retain UTC semantics |
| `DATE` | `DateType` / `DATE` | Used for derived business dates |

Required Spark session settings should include UTC timezone and explicit Iceberg extensions/catalog configuration. Exact Spark and Iceberg runtime versions must be pinned and tested together.

### 7.5 Schema and malformed-record policy

- Missing optional source fields may become null only when allowed by the declared schema.
- Missing required fields, invalid decimal values, malformed timestamps, unknown source tables, unsupported operations, or invalid business keys are quarantined.
- Additive nullable fields may be accepted only after the schema registry/configuration and target Iceberg schema are updated intentionally.
- Type changes, field removals, renames, and semantic changes require a migration plan and compatibility tests.
- Preserve the raw Bronze payload for every rejected record and record its manifest, event identity, reason code, and normalizer version.
- Do not silently drop records or substitute zero values for malformed numeric fields.

## 8. Deduplication, ordering, and event processing strategy

### 8.1 Event identity

The primary transport identity is:

```text
event_id = SHA256(topic + "|" + partition + "|" + offset)
```

This is stable for a redelivery of the same Kafka record. It is not a universal semantic identity for a database change that a connector reset republishes with new Kafka coordinates.

### 8.2 Deduplication stages

1. Validate `event_id` exists and matches the expected format/derivation where fields are available.
2. Remove duplicate `event_id` values within the selected manifest set.
3. If the same `event_id` appears with conflicting payload or source metadata, fail the batch and quarantine the conflicting copies.
4. Use target-table metadata to make repeated application a no-op.
5. For event-derived append-only tables, use deterministic event keys and `MERGE` semantics so the same event cannot create multiple logical rows.

For the MVP, the processor does not need a separate global event-ledger table if target-level idempotency is implemented correctly. A future event ledger may be added if operational volume or audit requirements justify it.

### 8.3 Per-key ordering

Kafka preserves order within one topic-partition. Because each source table topic is keyed by its source primary key, changes for a given entity remain ordered while the partition count and partitioning strategy remain unchanged.

Use the following ordering tuple for a source entity:

1. Topic identity and partition (must match the entity's configured source topic).
2. Kafka offset (primary deterministic order within that partition).
3. Source LSN and transaction metadata for audit and consistency diagnostics.

Do not compare offsets from different partitions or topics as if they were globally comparable. Do not use ingestion timestamp alone to overwrite newer state.

A record that is older than the target row's last applied transport position must not overwrite the row. If its order cannot be determined safely, quarantine it and require replay/reconciliation rather than silently choosing a winner.

### 8.4 Do not collapse all events to the latest row

Current-state tables may use a latest-state reduction only after all event side effects have been derived.

The processor must retain the complete ordered event sequence for:

- Customer tracked-attribute changes used by SCD Type 2.
- Inventory changes used by the inventory movement fact.
- Any future event-derived facts or audit outputs.

For ordinary current-state upserts, multiple records for the same business key in a bounded batch may be reduced to the latest valid event only if no history or movement logic depends on intermediate states.

### 8.5 Cross-topic relationships

Kafka has no global ordering guarantee across the seven topics. An order, its order items, and its payment may be delivered or processed independently.

Rules:

- Merge each source table into its own Silver target.
- Keep the original source foreign keys in Silver.
- Run Gold facts after their required Silver inputs are available.
- Run referential-integrity checks before publishing Gold.
- Retry temporarily unresolved parent relationships within a bounded grace period.
- Quarantine records with permanently missing parents or invalid references; do not fabricate parent records.
- Recompute affected Gold keys/groups when a late parent or child record becomes available.

## 9. Silver current-state processing

### 9.1 Common Silver technical metadata

Every current-state table includes all source business columns plus:

| Column | Type | Purpose |
|---|---|---|
| `is_deleted` | BOOLEAN | Logical tombstone after a source delete |
| `last_event_id` | STRING | Event identity that last changed the row |
| `last_source_lsn` | STRING / NULL | Source position for audit and ordering diagnostics |
| `last_source_timestamp` | TIMESTAMP / NULL | Source event time |
| `last_topic` | STRING | Topic of the last applied record |
| `last_partition` | INT | Partition of the last applied record |
| `last_offset` | BIGINT | Offset of the last applied record |
| `processed_at` | TIMESTAMP | Spark processing time in UTC |

Retain all columns even where a particular target table has lower operational need. They provide consistent debugging and lineage.

### 9.2 Current-state merge contract

For each table:

1. Select valid `r`, `c`, and `u` records with a non-null `after` image.
2. Select `d` records with a recoverable business key.
3. Deduplicate and sequence records per business key.
4. Apply only events newer than the target's recorded event position.
5. Upsert the `after` image and technical metadata for `r`, `c`, or `u`.
6. For `d`, retain the last known business columns and set `is_deleted = true`, with delete-event metadata.
7. Never physically delete a Silver current-state row in the MVP.
8. Reapplying the same event must not change the logical result.

### 9.3 Generic Spark SQL merge pattern

The following is conceptual SQL. Actual table/column identifiers must be selected from a fixed allowlist; do not interpolate arbitrary event-supplied names into SQL.

```sql
MERGE INTO silver.customers_current AS target
USING staged_customer_changes AS source
ON target.customer_id = source.customer_id
WHEN MATCHED
  AND source.event_is_newer = TRUE
  AND source.op IN ('r', 'c', 'u')
THEN UPDATE SET
  target.name = source.name,
  target.email = source.email,
  target.city = source.city,
  target.state = source.state,
  target.country_code = source.country_code,
  target.is_active = source.is_active,
  target.created_at = source.created_at,
  target.updated_at = source.updated_at,
  target.is_deleted = FALSE,
  target.last_event_id = source.event_id,
  target.last_source_lsn = source.source_lsn,
  target.last_source_timestamp = source.source_event_timestamp,
  target.last_topic = source.topic,
  target.last_partition = source.partition,
  target.last_offset = source.offset,
  target.processed_at = current_timestamp()
WHEN MATCHED
  AND source.event_is_newer = TRUE
  AND source.op = 'd'
THEN UPDATE SET
  target.is_deleted = TRUE,
  target.last_event_id = source.event_id,
  target.last_source_lsn = source.source_lsn,
  target.last_source_timestamp = source.source_event_timestamp,
  target.last_topic = source.topic,
  target.last_partition = source.partition,
  target.last_offset = source.offset,
  target.processed_at = current_timestamp()
WHEN NOT MATCHED
  AND source.op IN ('r', 'c', 'u')
THEN INSERT (...)
WHEN NOT MATCHED
  AND source.op = 'd'
THEN INSERT (customer_id, is_deleted, last_event_id, ...)
VALUES (source.customer_id, TRUE, source.event_id, ...);
```

The final unmatched-delete behaviour requires a valid source key. It may create a tombstone-only row with nullable business attributes if the entity was not previously observed in Bronze. The implementation must handle this deliberately and ensure the table schema supports the documented policy. If the key is invalid, quarantine the record instead.

### 9.4 Table-specific transformation notes

| Source table | Target | Key | Important handling |
|---|---|---|---|
| `customers` | `customers_current` | `customer_id` | Normalize email according to source constraint; maintain customer history separately |
| `sellers` | `sellers_current` | `seller_id` | Preserve seller attributes; deletion becomes tombstone |
| `products` | `products_current` | `product_id` | Preserve purchase-time prices in order items; current product price is not historical order price |
| `orders` | `orders_current` | `order_id` | Preserve status and monetary values; do not recalculate totals from current product prices |
| `order_items` | `order_items_current` | `order_item_id` | Preserve source `line_total`; validate it against quantity, price, and discount |
| `payments` | `payments_current` | `payment_id` | Treat each payment attempt as its own row; preserve refund/status semantics |
| `inventory` | `inventory_current` | `inventory_id` | Preserve on-hand/reserved/available values and derive movement records from every relevant event |

### 9.5 Silver quality gates

Required checks after merges:

- Exactly one logical current-state row per source key.
- No null business keys.
- No duplicate `last_event_id` effects within the same target application.
- Numeric and timestamp types match the schema contract.
- Monetary values remain decimal and satisfy non-negative constraints.
- Source status values belong to documented enumerations.
- Source foreign-key relationships are valid once the bounded snapshot/incremental input set is expected to be complete.
- Deletes result in `is_deleted = true`, not physical removal.

## 10. Customer SCD Type 2 processing

### 10.1 Scope and tracked attributes

Target: `silver.customer_history`  
Grain: one row per customer attribute version, including a current deletion-marker version.  
Tracked attributes in the MVP: `name`, `email`, and `city`.

Changes to `state`, `country_code`, or `is_active` update `customers_current` but do not create a new SCD Type 2 version unless the tracking policy is explicitly changed and tested.

### 10.2 Required columns

| Column | Type | Rule |
|---|---|---|
| `customer_version_key` | STRING | Deterministic SHA-256 derived from `customer_id` + `source_event_id` |
| `customer_id` | BIGINT | Source business key |
| `name` | STRING | Tracked attribute |
| `email` | STRING | Tracked attribute |
| `city` | STRING | Tracked attribute |
| `valid_from` | TIMESTAMP | Inclusive start, UTC |
| `valid_to` | TIMESTAMP / NULL | Exclusive end; null for current version |
| `is_current` | BOOLEAN | Exactly one true version per customer with history |
| `is_deleted` | BOOLEAN | Current version is a deletion marker |
| `source_event_id` | STRING | Event that created the version |
| `source_lsn` | STRING / NULL | Source position |
| `source_timestamp` | TIMESTAMP / NULL | Original source event time |
| `processed_at` | TIMESTAMP | Processing time in UTC |

### 10.3 Baseline snapshot behaviour

For the first snapshot `r` event for a customer:

- Insert one baseline version.
- Use source `created_at` as `valid_from` when it is valid and non-null.
- Preserve the Debezium source timestamp and Bronze ingestion timestamp separately.
- Document the baseline as the start of the observed profile state, not proof of the exact date each attribute first became true.
- Do not invent historical versions before CDC was enabled.

### 10.4 Change-detection algorithm

For each customer's full ordered event sequence:

1. Ignore a repeated `source_event_id`/`event_id` already reflected in the deterministic version key or target state.
2. Read the current non-deleted SCD version.
3. Compare `name`, `email`, and `city` using null-safe equality.
4. If no tracked attribute changed, do not create a new version.
5. If a tracked attribute changed, close the existing current version and insert one new version.
6. If a delete event occurs, close the current non-deleted version and insert a current deletion-marker version with the last known descriptive values.
7. Ensure exactly one current version exists after the operation.

### 10.5 Validity timestamp handling

Use Debezium/source event time when available and reliable. Preserve the original timestamp in `source_timestamp` regardless of any correction.

Because two changes can share a millisecond timestamp or arrive with an unusable timestamp, the transformation must guarantee strictly increasing validity starts for successive versions of the same customer. If the next event's timestamp is not greater than the existing `valid_from`, assign:

```text
valid_from = previous_valid_from + 1 microsecond
```

Set a quality warning/metric `scd2_timestamp_adjusted = true` for that version. This preserves a valid half-open interval `[valid_from, valid_to)` while retaining the unmodified event timestamp for audit. Never adjust timestamps silently.

### 10.6 Idempotent SCD writes

- Generate `customer_version_key = SHA256(customer_id + '|' + source_event_id)` deterministically.
- Before inserting, test for that key in `customer_history`.
- Use an Iceberg `MERGE` keyed on `customer_version_key` for inserts and a separate deterministic update of the previously current version.
- Replaying a version-creating event must not insert another row.
- Non-tracked attribute updates do not create a history row and therefore leave no `source_event_id` footprint. On force-replay, compare those events against the version that was open at the event timestamp (half-open `[valid_from, valid_to)`), not only against the later `is_current` row. Otherwise a historical no-op can look like a tracked change relative to a newer version and incorrectly grow `customer_history` (often via `scd2_timestamp_adjusted`).
- Load SCD2 timestamps via timezone-stable values (for example `unix_micros`) and keep the Spark/JVM session in UTC. Naively attaching `tzinfo=UTC` to PySpark `collect()` timestamps is unsafe when the JVM default zone is local (for example `Asia/Kolkata`) and shifts as-of comparisons.
- A batch that fails after closing the previous version but before inserting the new one must be safe to rerun. The operation should be implemented as a deterministic Spark job with re-check/reconciliation logic, not as an assumption of multi-statement atomicity across two writes.
- After every run, assert one current version per customer and no overlapping intervals.

### 10.7 Initial snapshot limitation

The initial Debezium snapshot reflects the row state at snapshot time. It cannot reconstruct profile changes that happened before capture started. The initial `created_at` baseline is therefore an approximation. Full history requires a separately supplied change log and is outside MVP scope.

## 11. Inventory movement processing

### 11.1 Purpose

`inventory_current` holds the latest stock position. `gold.fact_inventory_movements` preserves each relevant stock-changing event as an append-only analytical record.

### 11.2 Movement mapping

| Debezium operation | Movement event type | Delta calculation |
|---|---|---|
| Snapshot `r` | `SNAPSHOT` | Opening balance; zero delta or explicit opening quantity fields |
| Insert `c` | `INSERT` | After quantities as initial quantity added |
| Update `u` | `UPDATE` | `after` quantity minus `before` quantity |
| Delete `d` | `DELETE` | Last known quantity from `before`; record the removal/deletion event |
| Tombstone | None | No movement; transport-only record |

For update events:

```text
delta_on_hand  = after.quantity_on_hand  - before.quantity_on_hand
delta_reserved = after.quantity_reserved - before.quantity_reserved
delta_available = after.quantity_available - before.quantity_available
```

For `SNAPSHOT`, store the opening quantities as separate `quantity_on_hand_after`, `quantity_reserved_after`, and `quantity_available_after` fields, with deltas set to zero. This avoids conflating baseline stock with a movement that occurred during CDC capture.

### 11.3 Before-image requirement

`public.inventory` uses `REPLICA IDENTITY FULL` per `DATABASE_DESIGN.md`. If an update event lacks a required before-image, quarantine it from movement derivation while still allowing a valid after-image to update `inventory_current`. Emit a metric and do not silently write zero deltas.

### 11.4 Deterministic movement identity

Use `event_id` as the logical key for `fact_inventory_movements`. Apply an Iceberg `MERGE` so reprocessing the same event does not create a duplicate movement. Retain source business key, product, warehouse, event type, before/after quantities, deltas, source time, and event lineage.

## 12. Gold dimensional and analytical processing

### 12.1 Gold design principles

- Gold is derived only from validated Silver inputs.
- The grain and logical key for each dataset must match `DATABASE_DESIGN.md`.
- Gold facts should be reproducible from Silver and Bronze.
- Gold updates must be idempotent.
- When a source update changes a current-state fact or aggregate, recompute affected keys/partitions rather than blindly appending.
- Retain source business keys and relevant event/processing lineage.

### 12.2 Fact and dimension build rules

| Gold table | Grain / logical key | Transformation |
|---|---|---|
| `fact_orders` | One row per `order_id` | Merge non-deleted order current state; resolve customer version applicable at `ordered_at` |
| `fact_order_items` | One row per `order_item_id` | Merge non-deleted order-item state; retain purchase-time `unit_price`, discount, and `line_total`; join required order/product context |
| `fact_payments` | One row per `payment_id` | Merge each payment attempt's current state; retain amount, refund, method, status, currency, and payment date |
| `fact_inventory_movements` | One row per `event_id` | Append/merge every snapshot, insert, update, and delete movement event |
| `dim_customer` | One row per `customer_version_key` | Reflect `customer_history` including half-open validity intervals |
| `dim_product` | One current row per `product_id` | Type 1 projection of `products_current`; exclude deleted products from active analysis by default but retain tombstone handling in Silver |
| `daily_sales` | `business_date` + `currency` | Recompute from `fact_orders` using documented status/value definitions |
| `payment_performance` | `payment_date` + method + status + currency | Recompute from `fact_payments` using documented payment-date and success/refund definitions |

### 12.3 Customer dimension lookup

For each order, resolve the customer version whose interval contains `ordered_at`:

```sql
order.ordered_at >= customer.valid_from
AND (customer.valid_to IS NULL OR order.ordered_at < customer.valid_to)
```

The match must be unique. If no version exists or multiple versions match, quarantine the affected Gold row from publication and fail the referential quality gate for the affected run. Do not silently attach the latest customer profile to a historical order.

### 12.4 `fact_orders`

**Grain:** one row per order.  
**Key:** `order_id`.

Required business columns include order ID, customer ID, applicable `customer_version_key`, UTC `business_date`, status, currency, subtotal, tax, shipping, discount, order total, ordered timestamp, cancellation timestamp, and source/processing metadata.

Use current-state order values. Because this is a current-state fact, a later cancellation, return, or correction can change the historical row and its daily aggregate membership.

### 12.5 `fact_order_items`

**Grain:** one row per order line.  
**Key:** `order_item_id`.

Preserve source `unit_price`, quantity, discount, and `line_total`. Never recompute an old order line using the current product catalogue price. Join order and product dimensions for analysis only; keep the source foreign keys in the fact.

### 12.6 `fact_payments`

**Grain:** one row per payment attempt/record.  
**Key:** `payment_id`.

A new payment attempt creates a new row. A status/refund update changes the existing row's current state. Do not count each CDC update as a separate payment attempt.

`payment_date` is derived from `processed_at` when present; otherwise use `created_at`. Normalize both to UTC before deriving date.

### 12.7 `dim_customer` and `dim_product`

- `dim_customer` mirrors the SCD Type 2 history keyed by `customer_version_key`.
- `dim_product` is Type 1 and contains the latest product name/category/seller/current price/status. Historical purchase price remains in `fact_order_items`.
- Do not create a product Type 2 history for the MVP unless the PRD and database design are formally updated.

### 12.8 `daily_sales`

**Grain:** `business_date` + `currency`.

Definitions from `DATABASE_DESIGN.md`:

- `order_count`: count of non-deleted orders placed on the date.
- `delivered_order_count`: count whose current status is `delivered`.
- `cancelled_order_count`: count whose current status is `cancelled`.
- `gross_order_value`: sum of `order_total` for non-deleted orders excluding `cancelled` and `returned`.
- `delivered_order_value`: sum of `order_total` for orders currently `delivered`.

When an order changes, recompute the affected `(business_date, currency)` group. If an order's `ordered_at` date or currency changes, recompute both its old and new groups.

### 12.9 `payment_performance`

**Grain:** `payment_date` + `payment_method` + `payment_status` + `currency`.

Definitions:

- `payment_count`: count of payment records in the group.
- `payment_amount`: sum of amounts.
- `refunded_amount`: sum of refund amounts.
- `successful_payment_count`: count with `captured`, `partially_refunded`, or `refunded` status.
- `failed_payment_count`: count with `failed` status.

Recompute both old and new aggregate groups whenever a payment's date, method, status, or currency changes.

### 12.10 Incremental aggregate recomputation

Do not append aggregate rows for every incoming CDC event. Current-state facts can change, so aggregate tables need deterministic upsert/replacement semantics.

For each processing run:

1. Derive the set of changed order IDs and payment IDs from the validated canonical events.
2. Read prior Gold rows for those keys to identify old aggregate groups.
3. Read the latest Silver state to identify new aggregate groups.
4. Form the union of old and new date/dimension groups.
5. Recompute those groups from the authoritative fact table/Silver state.
6. Merge the new aggregate rows into Gold.
7. Remove a group only when its recomputed result has no contributing rows, using a controlled Iceberg `MERGE`/delete operation supported by the pinned runtime.
8. Validate aggregates against source fact inputs.

For small local seed profiles, a full rebuild of Gold is an acceptable debugging path. The incremental path must still be implemented and tested for this project.

## 13. Iceberg table design and write strategy

### 13.1 Catalogs

| Environment | Catalog | Storage |
|---|---|---|
| Local | Iceberg `HadoopCatalog` | MinIO warehouse path |
| AWS demo | AWS Glue Data Catalog | S3 warehouse path |

The same logical namespace/table names and schema contracts must be used in both environments. Keep catalog names, warehouse paths, endpoints, and AWS region configurable.

### 13.2 Table format and runtime

- Use Iceberg format version 2 for tables requiring row-level `MERGE`/delete semantics, supported by the selected Spark/Iceberg runtime.
- Pin compatible Spark, Iceberg, Hadoop/AWS SDK, and Glue runtime versions.
- Configure the Iceberg Spark extensions required for `MERGE INTO` and row-level operations.
- Set Spark SQL session timezone to UTC.
- Use explicit table schemas and controlled migrations.
- Test local HadoopCatalog and AWS Glue Catalog separately; do not assume identical locking, catalog, or runtime behaviour.

### 13.3 Partitioning strategy

| Table family | Initial partitioning | Rationale |
|---|---|---|
| Silver current-state | Unpartitioned for MVP | Avoid high-cardinality/small partitions while tables are modest |
| `customer_history` | Unpartitioned initially; consider `months(valid_from)` after volume requires it | Customer history lookup and SCD merge |
| `fact_orders` | `months(business_date)` if volume justifies it | Date-oriented reporting |
| `fact_order_items` | `months(business_date)` if volume justifies it | Sales analysis by date |
| `fact_payments` | `months(payment_date)` | Payment date queries |
| `fact_inventory_movements` | `months(event_timestamp)` | Time-oriented inventory analysis |
| `dim_customer` | Mirror history partitioning only if justified | SCD validity queries |
| `dim_product` | Unpartitioned for MVP | Current dimension lookup |
| `daily_sales` | `months(business_date)` or unpartitioned at small scale | Small aggregate table |
| `payment_performance` | `months(payment_date)` or unpartitioned at small scale | Small aggregate table |

Do not partition by customer ID, product ID, order ID, or another high-cardinality business key. Apply partitioning based on measured query volume and data size, not theoretical scale alone.

### 13.4 Write sizing and file maintenance

- Avoid a small data file per Kafka record or manifest.
- Coalesce/repartition by table and partition strategy before writes where it reduces tiny files without causing skew.
- Start with a configurable target file size (for example, 128–256 MiB for larger cloud tables) and tune from actual data volume; local demonstration workloads will often produce smaller files.
- Use periodic Iceberg compaction/`rewrite_data_files` for tables with many small files.
- Expire snapshots only after the replay/rollback retention window and backup policy are defined.
- Remove orphan files only using Iceberg-aware procedures after an explicit safety interval.
- Never manually delete active Iceberg metadata JSON, manifest lists, or data files referenced by retained snapshots.

### 13.5 Commit boundaries and multi-table recovery

Iceberg commits are atomic per table, not across all Silver and Gold tables in the entire pipeline. A run may commit `customers_current` and then fail before `customer_history` or Gold completes.

Therefore:

- Maintain per-table commit/status details in the processing run record.
- Make every table write idempotent.
- Write the final `SUCCEEDED` batch/run marker only after all required table commits and quality gates finish.
- On retry, inspect committed table snapshots and re-run deterministic merges as needed.
- Do not assume that an Airflow task retry rolls back previously committed Iceberg tables.
- If a transformation bug caused incorrect committed rows, use a controlled Iceberg snapshot rollback or rebuild from Bronze; do not hide the issue by merely marking the run failed.

## 14. Processing orchestration with Airflow

### 14.1 Proposed DAG

```mermaid
flowchart TD
    A[start] --> B[discover_manifests]
    B --> C[claim_run_and_freeze_inputs]
    C --> D[validate_manifests_and_objects]
    D --> E[read_and_normalize_events]
    E --> F[deduplicate_and_order]
    F --> G[merge_silver_current_state]
    F --> H[apply_customer_scd2]
    F --> I[derive_inventory_movements]
    G --> J[silver_quality_checks]
    H --> J
    I --> J
    J --> K[build_gold_facts_and_dimensions]
    K --> L[recompute_gold_aggregates]
    L --> M[gold_reconciliation_checks]
    M --> N[write_success_markers]
    N --> O[publish_metrics]
```

### 14.2 Task responsibilities

| Task | Responsibilities | Retry guidance |
|---|---|---|
| `discover_manifests` | Find candidate manifests; reject unsupported versions | Safe to retry |
| `claim_run_and_freeze_inputs` | Persist input URI list, checksums, contract version, and lease | Idempotent by run ID |
| `validate_manifests_and_objects` | Check object size/checksum/schema/source allowlist | Retry transient object-store errors; fail deterministic corruption |
| `read_and_normalize_events` | Read selected objects; parse wrappers; normalize typed events | Retry infrastructure errors; quarantine bad rows |
| `deduplicate_and_order` | Deduplicate IDs; sort and validate per-key order | Deterministic for frozen input list |
| `merge_silver_current_state` | Merge seven current-state targets | Idempotent merge |
| `apply_customer_scd2` | Apply customer versions and interval rules | Idempotent deterministic version keys |
| `derive_inventory_movements` | Derive one movement per event | Merge by `event_id` |
| `silver_quality_checks` | Check uniqueness, relationships, types, SCD intervals, inventory deltas | Block downstream publication on critical failure |
| `build_gold_facts_and_dimensions` | Merge facts and dimensions from Silver | Idempotent by logical keys |
| `recompute_gold_aggregates` | Rebuild affected aggregate groups | Idempotent by aggregate grain |
| `gold_reconciliation_checks` | Compare facts/aggregates with Silver source inputs | Block success on critical mismatch |
| `write_success_markers` | Persist batch/run markers after verified commits | Idempotent marker write |
| `publish_metrics` | Emit duration, counts, lag, and quality metrics | Best effort after success; alert on failure |

### 14.3 Scheduling policy

- Initial snapshot processing: trigger after snapshot manifests are available; preferably process the complete baseline for all seven tables before initial Gold publication.
- Ongoing CDC: start with a configurable scheduled batch interval (for example, every 1–5 minutes locally if the workload supports it). This is a demonstration cadence, not a real-time SLA.
- Backfill: run as a separate DAG or explicit run mode with a frozen manifest range.
- Do not run two independent jobs that mutate the same Iceberg table set concurrently in the MVP.

## 15. Data quality and reconciliation

### 15.1 Critical Silver checks

| ID | Check | Expected result |
|---|---|---|
| SP-001 | Primary business keys | No null keys |
| SP-002 | Current-state uniqueness | At most one row per source key |
| SP-003 | Decimal correctness | Money columns use expected decimal precision/scale |
| SP-004 | Order total | `order_total = subtotal + tax + shipping - discount` |
| SP-005 | Order item total | `line_total = quantity * unit_price - discount_amount` |
| SP-006 | Payment refund | `0 <= refunded_amount <= amount`; status/refund consistency |
| SP-007 | Inventory bounds | Nonnegative quantities; reserved <= on hand |
| SP-008 | CDC ordering | No stale event overwrites newer row state |
| SP-009 | Delete semantics | CDC delete results in `is_deleted = true` |
| SP-010 | Event deduplication | No duplicate event effect for same event identity |
| SP-011 | Customer SCD2 | One current version; no overlapping intervals |
| SP-012 | SCD2 replay | Same source event does not create another history version |
| SP-013 | Inventory movement | Deltas equal after minus before for updates |
| SP-014 | Source relationships | Valid parent relationships after bounded source inputs are complete |

### 15.2 Critical Gold checks

| ID | Check | Expected result |
|---|---|---|
| GP-001 | Fact grain uniqueness | One row per documented logical key |
| GP-002 | Customer dimension lookup | Exactly one valid customer version per order where required |
| GP-003 | Product lookup | Each non-deleted order item resolves to a valid product dimension/current record |
| GP-004 | Inventory movement identity | One movement row per `event_id` |
| GP-005 | Daily sales reconciliation | Aggregate equals qualifying `fact_orders` rows for date/currency |
| GP-006 | Payment reconciliation | Aggregate equals `fact_payments` rows for date/method/status/currency |
| GP-007 | Currency isolation | Never aggregate different currency codes into one total |
| GP-008 | Deleted entities | Deleted/tombstoned records excluded from active entity metrics according to definitions |

### 15.3 Severity policy

- **Critical:** invalid key, checksum mismatch, conflicting duplicate, stale overwrite, broken SCD interval, invalid monetary precision, unreconciled aggregate. Block success marker.
- **Warning:** adjusted SCD timestamp, small late-arriving dependency, unexpected but supported nullable source field. Record metric and alert/annotate run.
- **Informational:** empty batch, no-op replay, expected tombstone, routine compaction. Log without paging.

### 15.4 Quarantine contract

Each quarantined record must retain:

- Raw Bronze object URI and manifest ID.
- `event_id`, topic, partition, and offset when available.
- Source table and business key when recoverable.
- Normalizer/processing version.
- Stable reason code and human-readable message.
- Processing run ID and timestamp.

Quarantine must not mutate or remove the original Bronze record. A corrected record may be replayed only after the schema/rule issue is fixed and the original input range is deliberately reprocessed.

## 16. Failure handling and recovery

| Failure | Expected behaviour | Recovery |
|---|---|---|
| Manifest missing | Do not process associated object | Wait for writer; investigate orphan after timeout |
| Object missing/checksum mismatch | Fail validation; no table writes | Restore/rewrite from Kafka if retained or recover from backup; investigate immutable-object conflict |
| Malformed wrapper/envelope | Quarantine record; fail critical batch according to policy | Fix converter/normalizer; replay original manifest range |
| Unsupported source table/op | Quarantine and alert | Update allowlist/schema mapping through reviewed change |
| Duplicate event in same input | Keep one identical copy; fail if payload conflicts | Inspect producer/manifest construction |
| Spark executor/job failure before commit | No success marker | Retry same frozen manifest list |
| Failure after one Silver table commits | Leave run incomplete; record table commit | Retry idempotent merge for all required targets |
| Failure during customer SCD2 sequence | Reconcile deterministic version key and current interval; do not assume cross-statement transaction | Rerun idempotent SCD operation and validate intervals |
| Failure after Gold facts but before aggregates | Run incomplete | Rebuild affected aggregates from Gold facts |
| Failure after all commits but before marker | Run appears incomplete | Verify snapshots/quality results, then safely rerun marker task |
| Stale/out-of-order event | Do not overwrite target | Quarantine; reconcile partition offsets/source LSN; replay in order |
| Connector reset republishes event with new offset | `event_id` differs | Use source-position/connector history or rebuild affected targets from a controlled Bronze range |
| Bad transformation released | Incorrect committed data possible | Roll back to a known Iceberg snapshot or rebuild target from Bronze after code fix |

### 16.1 Replay policy

- Replays use the exact manifest URI/checksum list from the original run or an explicitly declared backfill range.
- Reprocessing the same transport event must be a no-op in current-state tables once its effect is present.
- SCD2 version keys are deterministic by customer key and `source_event_id`.
- Inventory movement rows are keyed by `event_id`.
- Gold fact merges use business keys; aggregates are recomputed from authoritative fact inputs.
- If connector offsets were reset and new Kafka offsets were assigned, `event_id` deduplication alone is insufficient. Require a controlled target rebuild or source-position reconciliation.

### 16.2 Backfill and rebuild modes

Provide explicit run modes:

- `incremental`: process pending manifests since the last successful input set.
- `replay`: reprocess a specific saved manifest list.
- `backfill`: process a declared manifest/object range and update affected tables.
- `rebuild_silver`: create replacement Silver tables from a known Bronze boundary, validate, then switch/rename according to catalog capabilities.
- `rebuild_gold`: rebuild all Gold outputs from validated Silver tables.

Destructive rebuild modes must require an explicit confirmation parameter and must never be the default Airflow schedule.

## 17. Performance and cost controls

### 17.1 Spark execution

- Use a local Spark profile sized for the developer machine and a separate bounded AWS Glue profile.
- Avoid collecting full datasets to the driver; use distributed DataFrame operations.
- Broadcast only genuinely small dimensions after measuring size.
- Repartition only when it improves write distribution or reduces skew; do not repartition every stage by habit.
- Monitor shuffle read/write, spill, skewed tasks, executor memory, and output file counts.
- Use predicate pushdown and partition pruning where table design permits.
- Avoid expensive full-table `MERGE` scans where partition pruning or staged key filters are available.

### 17.2 Incremental processing

- Use frozen manifest lists rather than full Bronze prefix scans.
- Process only changed source keys for current-state/fact merges where safe.
- Recompute only the affected date/currency/method/status aggregate groups.
- Preserve all customer and inventory events required for historical side effects.
- Run full rebuilds only for initial setup, controlled recovery, or explicit demonstration.

### 17.3 AWS cost posture

- Develop and test locally with MinIO and local Spark first.
- Use AWS Glue and Athena only for bounded cloud demonstrations.
- Stop/avoid always-on resources not required by the run.
- Apply S3 lifecycle rules only after Bronze retention and replay needs are specified.
- Configure Athena workgroup output location and query-result retention separately from Bronze and Iceberg warehouse paths.
- Tag project resources and document cleanup commands in `DEPLOYMENT.md`.

## 18. Observability and operational metrics

### 18.1 Required run-level metrics

| Metric | Description |
|---|---|
| `manifests_discovered` | Candidate manifests found |
| `manifests_selected` | Frozen input manifests for run |
| `manifests_succeeded` / `manifests_failed` | Per-manifest completion counts |
| `records_read` | Bronze wrapper records read |
| `records_valid` / `records_quarantined` | Normalization outcomes |
| `events_deduplicated` | Duplicate event copies removed |
| `events_stale` | Events rejected as older than target state |
| `rows_inserted` / `rows_updated` / `rows_tombstoned` | Silver merge outcomes |
| `scd2_versions_inserted` | New customer history versions |
| `scd2_timestamp_adjustments` | SCD validity timestamp corrections |
| `inventory_movements_written` | Movement records merged |
| `gold_rows_inserted` / `gold_rows_updated` | Fact/dimension changes |
| `aggregate_groups_recomputed` | Gold aggregate groups rebuilt |
| `quality_checks_passed` / `quality_checks_failed` | Quality outcomes |
| `spark_job_duration_seconds` | Processing duration |
| `iceberg_commit_duration_seconds` | Commit latency by table |
| `input_bytes` / `output_bytes` | Data volume |

### 18.2 Logs and lineage

Every structured log record should include, where applicable:

- `run_id`
- `manifest_id` / `batch_id`
- `event_id`
- `source_table`
- `topic`, `partition`, `offset`
- `business_key_json`
- `target_table`
- `processing_version`
- `quality_rule_id` or `failure_reason`

Do not log secrets, full customer addresses, payment credentials, or unnecessary personal data. Use masked/synthetic data for the demonstration environment.

### 18.3 Alert conditions

- Manifest checksum or size mismatch.
- Quarantine rate above configured threshold.
- Processing lag exceeding the chosen demonstration target.
- Replication/ingestion backlog exceeds the Bronze retention safety window.
- Iceberg commit failures or concurrent-writer conflict.
- Critical Silver or Gold quality failure.
- SCD2 interval invariant failure.
- Unexpected large data-volume drop/increase.

Thresholds are environment-specific configuration, not hard-coded assumptions.

## 19. Testing strategy

### 19.1 Unit tests

Test pure transformation functions for:

- Debezium `r`, `c`, `u`, and `d` envelope normalization.
- Tombstone handling.
- Business-key extraction.
- Decimal and UTC timestamp conversion.
- Event identity and duplicate handling.
- Per-key event ordering and stale-event rejection.
- Customer tracked-attribute comparisons.
- SCD2 key generation, interval closing, replay, and timestamp adjustment.
- Inventory before/after delta calculations.
- Gold business-date and payment-date derivation.
- Aggregate metric definitions.

### 19.2 Integration tests

Use a disposable local environment with PostgreSQL, Debezium, Kafka, MinIO, Spark, and Iceberg.

Required scenarios:

1. Process all seven table snapshot events and verify current-state row counts.
2. Process an insert, update, and delete for each supported entity type where source constraints permit.
3. Verify a tombstone does not create a second business delete.
4. Reprocess the same manifest and verify no duplicate current state, SCD2 version, or inventory movement.
5. Process several customer tracked-attribute changes and verify ordered history intervals.
6. Process customer non-tracked attribute changes and verify no unnecessary SCD2 row.
7. Process inventory update and reconcile before/after deltas.
8. Process order, order-item, and payment records across independent topics and verify Gold reconciliation after all parents are present.
9. Update/cancel/return an order and verify affected daily sales groups are recomputed.
10. Update payment status/refund and verify payment performance group changes correctly.
11. Verify all output tables are queryable through the configured local engine/catalog.

### 19.3 Failure-injection tests

- Stop Spark before any table commit.
- Stop Spark after one Silver table commits.
- Stop Spark after all table commits but before final success marker.
- Present a data object with a missing manifest.
- Present a manifest with a bad checksum.
- Duplicate identical events within a batch.
- Duplicate the same event across two manifests.
- Present conflicting payloads with the same `event_id`.
- Present an event older than the target's last applied event.
- Present an inventory update with missing before-image.
- Present a customer update with an invalid timestamp.
- Simulate a connector reset/republication with a new Kafka offset and verify the controlled recovery path is invoked.

### 19.4 Gold reconciliation tests

- Compare `fact_orders` totals/status populations with non-deleted `orders_current` for the same scope.
- Compare `fact_order_items` values with non-deleted `order_items_current`.
- Compare `fact_payments` with non-deleted `payments_current`.
- Compare `daily_sales` to qualifying `fact_orders` by date and currency.
- Compare `payment_performance` to `fact_payments` by date, method, status, and currency.
- Verify `fact_inventory_movements` event identity uniqueness and update deltas.

### 19.5 Acceptance criteria

Processing is considered MVP-complete when:

- [ ] Every valid Bronze manifest is discovered and validated before processing.
- [ ] Malformed, missing, or corrupt inputs are blocked or quarantined with traceable reasons.
- [ ] All seven Debezium table topics are normalized using explicit schemas.
- [ ] Snapshot, insert, update, delete, and tombstone semantics are implemented.
- [ ] Silver current-state tables contain at most one logical row per business key.
- [ ] Silver deletes retain tombstones and do not physically remove entity records.
- [ ] Reprocessing the same manifest is idempotent.
- [ ] Stale events cannot overwrite newer state.
- [ ] Customer SCD Type 2 meets key, current-version, interval, and replay invariants.
- [ ] Inventory movement deltas reconcile with before/after source images.
- [ ] Gold facts and dimensions match documented grains and business rules.
- [ ] Daily sales and payment performance aggregates reconcile with fact inputs.
- [ ] Critical quality failures prevent the success marker.
- [ ] Partial multi-table commits can be safely retried.
- [ ] Local MinIO/HadoopCatalog and AWS S3/Glue modes use the same logical schemas.
- [ ] Logs and metrics allow a reviewer to trace a source event to its Silver and Gold effects.

## 20. Recommended implementation sequence

### Phase 1 — Processing foundation

1. Create a Python package for processing configuration and table mappings.
2. Define explicit Bronze wrapper, manifest, canonical-event, and source table schemas.
3. Implement manifest discovery, validation, and frozen run inputs.
4. Implement JSONL/GZIP readers and Debezium normalizers.
5. Add unit tests for all operations and type conversions.

### Phase 2 — Silver current state

1. Configure local Iceberg HadoopCatalog and MinIO warehouse.
2. Create seven Silver current-state tables with common metadata.
3. Implement event deduplication and per-key ordering.
4. Implement idempotent `MERGE` for snapshot/create/update/delete.
5. Add tombstone and stale-event tests.

### Phase 3 — History and event-derived records

1. Implement customer SCD Type 2 history.
2. Implement inventory movement derivation.
3. Add deterministic event/version keys and replay tests.
4. Add SCD interval and inventory reconciliation quality checks.

### Phase 4 — Gold models

1. Create facts and dimensions using exact documented grains.
2. Implement customer version lookup for orders.
3. Implement daily sales and payment performance aggregates.
4. Add affected-group recomputation and reconciliation tests.

### Phase 5 — Orchestration and operations

1. Build the Airflow DAG with explicit task boundaries.
2. Implement run claims, processing markers, and partial-commit recovery.
3. Add structured logs, metrics, and quarantine outputs.
4. Execute failure-injection and replay tests.

### Phase 6 — AWS demonstration

1. Configure S3 warehouse and Glue Data Catalog.
2. Run a bounded AWS Glue Spark processing job.
3. Query Gold tables with Athena.
4. Capture cost, runtime, row counts, and query screenshots for the README.
5. Add cleanup instructions and destroy temporary resources.

## 21. Repository structure

The implementation should fit the overall repository layout agreed in `ARCHITECTURE.md` and `INGESTION_PIPELINE.md`.

```text
processing/
  __init__.py
  config.py
  schemas/
    bronze_wrapper.py
    canonical_event.py
    source_tables.py
  discovery/
    manifest_reader.py
    manifest_validator.py
    run_inputs.py
  normalization/
    debezium_parser.py
    type_conversion.py
    table_mappers.py
  deduplication/
    event_identity.py
    ordering.py
  silver/
    current_state.py
    customer_scd2.py
    inventory_movements.py
  gold/
    facts.py
    dimensions.py
    daily_sales.py
    payment_performance.py
  quality/
    silver_checks.py
    gold_checks.py
    reconciliation.py
  control/
    run_state.py
    markers.py
    quarantine.py
  maintenance/
    compact_tables.py
    expire_snapshots.py

orchestration/
  airflow/
    dags/
      ecommerce_processing_dag.py

tests/
  unit/
    test_debezium_parser.py
    test_type_conversion.py
    test_event_ordering.py
    test_customer_scd2.py
    test_inventory_movements.py
    test_gold_aggregates.py
  integration/
    test_snapshot_processing.py
    test_cdc_replay.py
    test_iceberg_merges.py
    test_gold_reconciliation.py
  resilience/
    test_partial_commit_recovery.py
    test_manifest_corruption.py
```

The exact module boundaries may change during implementation, but keep transformation logic independent from Airflow operators and environment-specific catalog setup.

## 22. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Iceberg `MERGE` behaviour differs across pinned runtimes | Failed or incorrect row-level updates | Pin versions and run local/AWS integration tests |
| Concurrent Spark writers modify the same table | Commit conflicts or lost updates | Serialize processing writers for MVP |
| Multi-table processing is only partially committed | Silver/Gold inconsistency during failure | Per-table commit tracking, idempotent retries, final success marker last |
| Same logical event reappears with new Kafka coordinates after connector reset | Transport `event_id` no longer deduplicates it | Reconcile source position/connector history or controlled rebuild |
| Timestamp ties/out-of-order customer changes | Invalid SCD intervals | Deterministic per-key ordering, explicit timestamp adjustment metric, interval checks |
| Snapshot baseline is mistaken for full historical profile | Misleading customer history | Document the baseline approximation and history boundary |
| Cross-topic arrival order differs | Temporary missing parent relationships | Independent Silver merges, bounded retry, Gold referential quality gates |
| Inventory before-image missing | Incorrect stock deltas | Require full replica identity; quarantine movement and alert |
| Tiny Iceberg files accumulate | Slow queries and expensive metadata operations | Batch writes and schedule Iceberg-aware compaction |
| Unbounded full-table `MERGE` / aggregate rebuild | High Spark and cloud cost | Stage changed keys and recompute affected groups; reserve rebuild for explicit modes |
| Schema change breaks normalizer | Failed processing or silent loss | Versioned schema contract and compatibility tests |
| Quarantine becomes a silent data sink | Incomplete analytics | Monitor quarantine counts, reason codes, and age; require resolution/replay |

## 23. Related documents and ownership boundaries

| Document | Owns |
|---|---|
| `PRD.md` | Product problem, scope, functional requirements, non-functional requirements, success metrics, and acceptance scenarios |
| `ARCHITECTURE.md` | System boundaries, components, deployment topology, architecture decisions, and cross-system flows |
| `DATABASE_DESIGN.md` | PostgreSQL source schema, constraints, CDC topic/key mapping, Bronze event identity, Silver/Gold contracts, and business grains |
| `INGESTION_PIPELINE.md` | Seed generation, source loading, logical replication, Debezium, Kafka, Bronze writer, manifests, and offset safety |
| `PROCESSING_PIPELINE.md` | Manifest processing, normalization, deduplication, ordering, Silver/Gold transformations, Iceberg writes, and processing recovery |
| `DEPLOYMENT.md` | Container/runtime deployment, Terraform resources, environment setup, AWS permissions, and teardown |
| `TESTING_STRATEGY.md` | Cross-system test environments, test data, end-to-end scenarios, and release gates |
| `FAILURE_RECOVERY.md` | Incident workflow, partial-commit recovery, replay/rebuild, and recovery evidence |

If implementation reveals a schema mismatch, update the owning contract document first, then update this processing specification and the affected tests. Do not silently introduce new source columns, business keys, or Gold metrics only in Spark code.

---

## Appendix A — Processing review checklist

### Inputs and control

- [ ] Processing reads only manifested Bronze objects.
- [ ] Manifest and data object size/checksum are validated.
- [ ] Input manifest list is frozen per run and available for replay.
- [ ] Only one active writer mutates the target table set in MVP.

### Normalization and correctness

- [ ] All seven source tables use explicit schemas.
- [ ] `r`, `c`, `u`, `d`, and tombstone semantics are handled.
- [ ] Money remains decimal; timestamps are UTC.
- [ ] Unknown fields and malformed records follow the documented quarantine policy.
- [ ] Event identity is retained from Bronze.

### Silver

- [ ] Current-state merges are idempotent and ordered per key.
- [ ] Deletes create logical tombstones.
- [ ] Customer SCD Type 2 is deterministic and interval-valid.
- [ ] Inventory movements reconcile with source before/after images.

### Gold

- [ ] Fact grains and logical keys match `DATABASE_DESIGN.md`.
- [ ] Customer version lookup is time-valid and unique.
- [ ] Order and payment facts represent current record state, not every CDC update as a new business transaction.
- [ ] Aggregates are recomputed for impacted groups and reconcile to fact inputs.

### Recovery and operations

- [ ] Replaying a batch is safe after partial commits.
- [ ] Success markers are written only after all required commits and checks.
- [ ] Quarantine is traceable to raw Bronze inputs.
- [ ] Metrics and logs can trace an event through Silver and Gold.
- [ ] Local and AWS modes share schemas and transformation logic.
- [ ] Compaction, snapshot expiration, and orphan cleanup are Iceberg-aware and retention-safe.
