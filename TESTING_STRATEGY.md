# Testing Strategy — Real-Time E-commerce CDC Lakehouse

| Document field | Value |
|---|---|
| Status | Proposed test plan; test implementation is to be delivered with each feature |
| Version | 1.0 |
| Last updated | 1 December 2026 |
| Parent documents | `PRD.md` v1.1, `ARCHITECTURE.md` v1.0, `DATABASE_DESIGN.md` v1.0, `INGESTION_PIPELINE.md` v1.0, `PROCESSING_PIPELINE.md` v1.0, `DEPLOYMENT.md` v1.0, `FAILURE_RECOVERY.md` v1.0 |
| Primary test framework | pytest |
| Integration environment | Docker Compose, PostgreSQL, Kafka, Kafka Connect/Debezium, MinIO, Spark, Iceberg, Airflow |
| Cloud validation | AWS S3, AWS Glue, Glue Data Catalog, Athena |

---

## 1. Purpose

This document defines how the Real-Time E-commerce CDC Lakehouse will be tested from individual Python functions through the full PostgreSQL-to-Athena data flow. It establishes test levels, environments, datasets, correctness invariants, failure scenarios, performance checks, evidence requirements, and release gates.

The goal is not merely to prove that every service starts. The tests must show that committed PostgreSQL changes are captured, durably landed in Bronze, processed into correct Iceberg tables, safely replayed after failures, and represented accurately in Gold analytical outputs.

The test strategy is based on the delivery model in the parent documents:

- PostgreSQL is the source of truth.
- Debezium captures committed changes from PostgreSQL WAL.
- Kafka transports snapshot and CDC records.
- The Bronze writer stores immutable JSONL/GZIP objects and manifests.
- Delivery is **at least once**, not end-to-end exactly once.
- Stable event identities, deterministic transformations, and idempotent writes prevent duplicate business effects.
- PySpark transforms bounded Bronze manifest sets into Iceberg Silver and Gold tables.
- Airflow orchestrates processing; it does not manage individual Kafka messages.
- Local development uses Docker Compose and MinIO; AWS validation uses S3, Glue, Glue Data Catalog, and Athena.

The tests must never claim stronger guarantees or performance than the configured test environment has demonstrated.

## 2. Testing objectives

1. **Correctness:** source changes are represented accurately in Silver and Gold.
2. **Completeness:** no committed event in the tested source range is silently lost.
3. **Replay safety:** duplicate delivery or repeated processing does not duplicate business state, SCD2 versions, inventory movements, or aggregates.
4. **Ordering safety:** an older event cannot overwrite a newer state for the same business key.
5. **Durability:** Kafka offsets are not committed before the corresponding Bronze manifest is durable.
6. **Traceability:** every processed result can be traced to source table/key, source metadata, Kafka coordinates, Bronze object/manifest, and processing run.
7. **Failure recovery:** interruptions at defined write/commit boundaries are recoverable and visible.
8. **Data quality:** invalid records are rejected or quarantined according to policy; critical quality failures block success markers.
9. **Portability:** local and AWS modes preserve the same logical object, event, and table contracts.
10. **Reproducibility:** the same seed, fixed test inputs, and pinned dependencies produce predictable results.
11. **Operational visibility:** test runs expose counts, offsets, lag/freshness, durations, failures, and reconciliation results.
12. **Cost discipline:** routine CI does not provision paid AWS infrastructure; cloud tests are bounded and explicitly triggered.

## 3. Test scope

### 3.1 In scope

- Python Faker seed generator and PostgreSQL source schema.
- Transaction simulator and business transaction rules.
- PostgreSQL logical replication prerequisites and Debezium connector behavior.
- Kafka topic, key, ordering, and event contracts.
- Bronze writer batching, immutable objects, manifests, checksums, offset commits, and restart behavior.
- Manifest discovery and processing input freezing.
- Debezium envelope normalization, type conversion, deduplication, ordering, and tombstone semantics.
- Silver current-state tables and delete handling.
- Customer SCD Type 2 history.
- Inventory movement derivation.
- Gold facts, dimensions, aggregates, and reconciliation.
- Iceberg commits, snapshots, retry behavior, and local/AWS catalog compatibility.
- Airflow DAG dependencies, retries, concurrency controls, and failure visibility.
- Data quality, monitoring, security checks, deployment, and documentation examples.
- Bounded performance and resource-use measurements.

### 3.2 Out of scope for the MVP

- Formal proof of end-to-end exactly-once processing across PostgreSQL, Kafka, object storage, Spark, and Iceberg.
- Multi-region disaster recovery or production-grade high availability.
- Broker-level fault tolerance from a single-broker local Kafka environment.
- Production-scale throughput claims based only on a developer laptop.
- Full historical reconstruction before CDC was enabled.
- Exhaustive AWS service penetration testing or compliance certification.
- Benchmark comparison against managed commercial data platforms.

These limitations must remain explicit in the README and project demonstration.

## 4. Quality model and test levels

| Level | Purpose | Typical tools | Runs when |
|---|---|---|---|
| L0 — Static checks | Catch formatting, syntax, unsafe configuration, and obvious defects | Ruff/formatter, mypy or selected type checker, SQL checks, Terraform validate | Every pull request |
| L1 — Unit tests | Verify small deterministic functions and transformation rules | pytest, parametrization, mocks | Every pull request |
| L2 — Component tests | Test one service adapter or processing component with controlled dependencies | pytest, temporary directories, local Spark, fake S3 client | Every pull request or main branch |
| L3 — Integration tests | Verify real interactions between connected services | Docker Compose, PostgreSQL, Kafka, Debezium, MinIO, Spark/Iceberg | Main branch and scheduled CI |
| L4 — End-to-end tests | Validate a complete source-to-query workflow | Full local stack and test fixtures | Main branch / release candidate |
| L5 — Resilience tests | Inject failures at persistence and commit boundaries | Docker controls, process termination, fault hooks | Scheduled CI and release candidate |
| L6 — AWS acceptance tests | Validate cloud-specific storage, catalog, Glue, and Athena behavior | Terraform, Glue, S3, Athena | Manual/protected release workflow |
| L7 — Performance tests | Measure bounded throughput, lag, runtime, file size, and resource use | pytest-benchmark or custom workload harness, Spark metrics, system metrics | Scheduled or manual benchmark run |

### 4.1 Test pyramid

The majority of tests should be deterministic unit and component tests. Full-stack CDC tests are slower and must target the critical contracts rather than duplicate every low-level edge case.

```mermaid
flowchart BT
    A[Unit tests — many, fast, deterministic]
    B[Component tests — focused service behavior]
    C[Integration tests — real dependent services]
    D[End-to-end and resilience tests — fewer, high value]
    E[AWS acceptance and performance runs — bounded, controlled]
    A --> B --> C --> D --> E
```

## 5. Test environments

### 5.1 Environment matrix

| Environment | Components | Test purpose | Cost posture |
|---|---|---|---|
| Local unit | Python process, temporary files, mocks | Function and transformation rules | Free/local |
| Local component | Local Spark, local Iceberg/HadoopCatalog or MinIO where needed | DataFrame logic, Iceberg merge semantics, manifest parsing | Free/local |
| Local integration | Docker Compose: PostgreSQL, Kafka, Kafka Connect/Debezium, MinIO, Bronze writer, Spark, Airflow | Actual CDC and local lakehouse interaction | Local compute |
| CI integration | Ephemeral Docker services with a small fixture dataset | Critical cross-service regression tests | CI compute |
| AWS acceptance | Local source/CDC may upload to S3; Glue, Glue Catalog, Athena | Cloud-specific compatibility and authorization | Short-lived paid usage |
| Benchmark | Configurable local profile; optional bounded Glue run | Performance and resource measurement | Explicitly scheduled |

### 5.2 Local integration dependencies

Use the pinned versions from the project lock/configuration files. Do not use floating `latest` tags. The local test profile should include only the services needed for the test being run.

Core services:

- PostgreSQL source database, isolated from the Airflow metadata database.
- Kafka broker and Kafka Connect with the Debezium PostgreSQL connector.
- MinIO for S3-compatible Bronze and local lakehouse storage where configured.
- Bronze writer.
- Spark with the pinned Iceberg runtime and local HadoopCatalog.
- Airflow and its separate metadata database for orchestration tests.

The local single-broker Kafka setup is suitable for functional testing but does not prove broker redundancy. Tests must not describe it as a highly available cluster.

### 5.3 Environment isolation

- Use a unique database/schema, Kafka topic prefix, object-store prefix, Iceberg warehouse, Airflow run ID, and temporary directory for each integration test run where practical.
- Never point automated destructive tests at a personal or shared development bucket.
- Separate source PostgreSQL from Airflow metadata PostgreSQL, even if both use the same local PostgreSQL server process.
- Do not include secrets in fixtures, logs, snapshots, failure messages, or test reports.
- Use unique test-run prefixes such as `test_run_id=<uuid>` for ephemeral object-store data.
- Provide deterministic cleanup. Test cleanup must never delete data outside the exact test prefix/database created by that test.

## 6. Test data and fixtures

### 6.1 Dataset profiles

The source generator must support three reproducible profiles.

| Profile | Intended use | Proposed volume |
|---|---|---|
| `smoke` | Fast unit/integration/E2E checks | A few customers, sellers, products, orders, items, payments, and inventory rows |
| `baseline` | Portfolio demonstration and reconciliation | PRD baseline: 10,000 customers, 500 sellers, 2,000 products, 25,000 orders, 50,000+ order items, 30,000+ payments, 2,000 inventory rows |
| `benchmark` | Configurable scale and performance experiments | Explicit row counts and operation rate supplied as parameters; do not imply a fixed production scale |

The actual generated counts for dependent tables such as order items and payments must be captured in the seed report and used as the expected test baseline. Do not assume a minimum row count is an exact count where the generator intentionally varies relationships.

### 6.2 Deterministic seed behavior

Required checks:

- A fixed random seed and identical profile produce the same logical data values and relationships.
- Re-running the seed command follows the documented reset/upsert policy and does not create uncontrolled duplicates.
- Generator output preserves primary-key uniqueness and all required foreign keys.
- Monetary values use decimal precision and valid currency codes.
- Source timestamps are timezone-aware and normalized to UTC.
- Business states are valid according to `DATABASE_DESIGN.md`.
- Seed report includes profile, seed, generated row counts by table, start/end times, and outcome.

Tests should compare logical records, not assume auto-generated timestamps or database sequence values are identical unless those values are explicitly controlled by the fixture.

### 6.3 Canonical test fixture scenarios

Maintain a small, human-readable fixture set that exercises:

1. Customer registration, profile update, and deletion.
2. Seller and product creation/update.
3. Order creation with multiple order items in one source transaction.
4. Payment success, failure, refund, and status change.
5. Inventory quantity increase/decrease, including a controlled before/after update.
6. Duplicate Kafka delivery of an identical event.
7. Two updates to the same entity key in the same partition.
8. A stale event arriving after a newer event in a deliberately constructed replay input.
9. Null-valued Kafka tombstone after a delete envelope.
10. Malformed JSON, missing business key, unknown table, and unsupported schema version.
11. Two customer tracked-attribute changes and a non-tracked-attribute change.
12. A failed processing run after one Iceberg table has committed.

### 6.4 Fixture ownership

| Fixture | Owner | Location |
|---|---|---|
| Source table rows and business states | Seed generator / database migrations | `tests/fixtures/source/` |
| Raw Debezium envelopes | CDC contract tests | `tests/fixtures/debezium/` |
| Bronze wrapper records | Ingestion contract tests | `tests/fixtures/bronze/` |
| Bronze manifests | Writer and discovery tests | `tests/fixtures/manifests/` |
| Expected Silver rows | Processing tests | `tests/fixtures/expected/silver/` |
| Expected SCD2 history | SCD2 tests | `tests/fixtures/expected/customer_history/` |
| Expected Gold aggregates | Analytics reconciliation tests | `tests/fixtures/expected/gold/` |

Fixtures must be small, version-controlled, synthetic, and reviewed when source or canonical schemas change.

## 7. Unit test strategy

Unit tests must not require live AWS resources, a running Kafka broker, or a live Debezium connector. Mock external interfaces only at the boundary; do not mock the internal transformation logic being tested.

### 7.1 Source data generation

| ID | Test | Expected result |
|---|---|---|
| UT-DATA-001 | Fixed-seed generation | Same seed/profile gives the same logical generated records |
| UT-DATA-002 | Primary-key uniqueness | No duplicate source primary keys |
| UT-DATA-003 | Foreign-key relationships | Every dependent row references an existing parent |
| UT-DATA-004 | Monetary constraints | Decimal precision, currency, discounts, and totals follow source rules |
| UT-DATA-005 | State transitions | Generated orders/payments use valid lifecycle states |
| UT-DATA-006 | UTC timestamps | All generated timestamps are timezone-aware and normalized |
| UT-DATA-007 | Repeatable load policy | Re-running generator follows documented reset/upsert behavior |
| UT-DATA-008 | Seed report | Counts by table match actual inserted rows |

### 7.2 Transaction simulator

| ID | Test | Expected result |
|---|---|---|
| UT-SIM-001 | Insert scenario | Executes a valid insert against PostgreSQL adapter |
| UT-SIM-002 | Update scenario | Updates only intended row and tracked columns |
| UT-SIM-003 | Controlled delete | Deletes only a designated test record |
| UT-SIM-004 | Multi-row transaction | Related order/order-item operations commit or roll back together |
| UT-SIM-005 | Invalid transition | Rejects business-invalid state transition |
| UT-SIM-006 | No direct Kafka publishing | Simulator code uses PostgreSQL only for business writes |
| UT-SIM-007 | Repeatable test mode | Fixed scenario inputs produce predictable operations |

### 7.3 Bronze writer and manifest logic

| ID | Test | Expected result |
|---|---|---|
| UT-BRZ-001 | Event identity | `SHA256(topic + "|" + partition + "|" + offset)` is deterministic |
| UT-BRZ-002 | Tombstone serialization | Null Kafka values are serialized as wrapper records with tombstone metadata |
| UT-BRZ-003 | Raw envelope preservation | Key and Debezium payload are not silently rewritten or dropped |
| UT-BRZ-004 | Batch identity | Same batch inputs and format policy produce the expected deterministic ID |
| UT-BRZ-005 | JSONL/GZIP encoding | Output can be decompressed and parsed one record per line |
| UT-BRZ-006 | Record count | Manifest count equals records actually serialized, including tombstones |
| UT-BRZ-007 | Checksum | SHA-256 matches the exact stored object bytes |
| UT-BRZ-008 | Offset range | First/last offsets reflect actual persisted records; non-contiguous offsets are not assumed dense |
| UT-BRZ-009 | Manifest ordering | Manifest is written only after successful data-object persistence |
| UT-BRZ-010 | Immutable conflict | Existing object with different content causes a safe failure, not silent overwrite |
| UT-BRZ-011 | Commit boundary | Kafka commit callback is not called before durable manifest confirmation |
| UT-BRZ-012 | Contiguous offset tracking | A later offset is not committed while an earlier consumed record in that partition is unpersisted |

### 7.4 CDC normalization and type conversion

| ID | Test | Expected result |
|---|---|---|
| UT-CDC-001 | Snapshot `r` | Normalized as initial row state |
| UT-CDC-002 | Create `c` | Uses the `after` image and business key |
| UT-CDC-003 | Update `u` | Uses the `after` image and retains `before` where required |
| UT-CDC-004 | Delete `d` | Derives key from Kafka key or validated `before` image |
| UT-CDC-005 | Tombstone | Does not create a second business delete |
| UT-CDC-006 | Unknown operation | Quarantined with stable reason code |
| UT-CDC-007 | Missing key | Quarantined; no guessed business key |
| UT-CDC-008 | Decimal mapping | Monetary values preserve exact decimal scale/precision |
| UT-CDC-009 | Timestamp mapping | Source, Kafka, and ingestion timestamps remain distinct and UTC-normalized |
| UT-CDC-010 | LSN preservation | Source LSN is preserved in a lossless string representation |
| UT-CDC-011 | Event ID | Same topic/partition/offset yields the same event ID |
| UT-CDC-012 | Conflicting duplicate | Same event ID with different payload is a critical error, not silently deduplicated |

### 7.5 Silver and Gold transformation logic

| ID | Test | Expected result |
|---|---|---|
| UT-SIL-001 | Current-state insert | Creates one current row per business key |
| UT-SIL-002 | Current-state update | Replaces state only when event ordering is newer |
| UT-SIL-003 | Stale event | Cannot overwrite a newer target row |
| UT-SIL-004 | Delete | Sets the documented logical-delete state; retains required history |
| UT-SIL-005 | Duplicate replay | Replaying same event has no additional business effect |
| UT-SIL-006 | Customer tracked change | Closes current SCD2 version and creates a new version |
| UT-SIL-007 | Customer non-tracked change | Updates current state but does not create an SCD2 version |
| UT-SIL-008 | Customer delete | Closes current version and creates a deletion-marker version according to design |
| UT-SIL-009 | SCD2 replay | Deterministic version key prevents duplicate versions |
| UT-SIL-010 | SCD2 timestamp collision | Ensures strictly increasing intervals and emits adjustment warning when needed |
| UT-SIL-011 | SCD2 interval invariant | Exactly one current row and no overlapping validity intervals per customer |
| UT-SIL-012 | Inventory update | Movement quantity equals after quantity minus before quantity |
| UT-SIL-013 | Inventory movement replay | Same event creates only one movement row |
| UT-GOLD-001 | Fact grain | One row per declared business grain |
| UT-GOLD-002 | Customer dimension lookup | Resolves the correct SCD2 version for the event/order time |
| UT-GOLD-003 | Currency isolation | Aggregates never combine different currencies without conversion policy |
| UT-GOLD-004 | Daily sales | Aggregate logic matches defined qualifying orders and date grain |
| UT-GOLD-005 | Payment performance | Aggregate logic matches payment date/status/method/currency grain |

## 8. Component test strategy

Component tests exercise real code with a controlled local dependency or local runtime, but do not require the full end-to-end platform.

### 8.1 PostgreSQL source component

- Apply all migrations to a clean database.
- Verify each of the seven source tables, keys, constraints, indexes, and timestamp behavior.
- Verify `inventory` replica identity configuration where required for before/after stock calculation.
- Confirm source publication includes exactly the seven approved tables.
- Confirm the Airflow metadata database/schema is not included in Debezium capture.
- Load the smoke profile and verify counts and relationships.
- Execute simulator scenarios and inspect committed source values.

### 8.2 Kafka and Debezium component

- Validate connector configuration before registration.
- Register connector and poll actual connector/task status; HTTP registration success alone is insufficient.
- Verify each source table publishes to the documented topic.
- Verify Kafka keys encode the expected source primary key.
- Verify snapshot events (`r`) are observable for pre-existing rows.
- Verify subsequent committed inserts, updates, and deletes produce the expected `c`, `u`, and `d` operations.
- Verify null-valued tombstones are handled as transport records, not JSON Debezium envelopes.
- Verify updates for one primary key remain in the same Kafka partition under unchanged partition count/key strategy.
- Restart Kafka Connect with persistent internal state and verify connector state resumes as expected.

### 8.3 Bronze writer component

Use a real Kafka test topic and MinIO test bucket/prefix.

- Verify JSONL/GZIP data object can be read back.
- Verify all manifest fields match actual records, bytes, offsets, and checksum.
- Verify objects without valid manifests are not discoverable by processing.
- Verify manifests with missing objects, wrong size, wrong checksum, unsupported version, or invalid topic/table mapping are rejected.
- Verify writer restart behavior across each persistence boundary listed in Section 12.
- Verify offsets are committed per topic-partition only after durable manifests.

### 8.4 Spark and Iceberg component

- Execute transformations with local Spark and deterministic Bronze fixtures.
- Verify canonical output schema and explicit type conversions.
- Verify current-state Iceberg `MERGE` behavior for insert, update, delete marker, duplicate, and stale event.
- Verify customer SCD2 changes and idempotent replay.
- Verify inventory movements are keyed by event identity.
- Verify Iceberg table snapshot metadata changes only when writes commit successfully.
- Verify a failed job before commit leaves no partially visible table state for that individual Iceberg commit.
- Verify table format/catalog settings use the pinned Spark/Iceberg runtime and are not inferred from unpinned defaults.

### 8.5 Airflow component

- Parse DAGs in CI and fail on import errors.
- Validate task dependencies and expected task IDs.
- Verify the main lakehouse DAG has one active run per table set for the MVP.
- Verify transient tasks retry as configured and deterministic data-quality failures fail the run.
- Verify an incomplete processing run does not write the success marker.
- Verify task/run metadata includes the frozen manifest list, checksums, processing contract version, and run ID.
- Verify Airflow does not consume Kafka messages directly; it triggers bounded Bronze processing.

## 9. Integration test strategy

Integration tests must use actual dependent services rather than mocks for the contract under test.

### 9.1 Source database and CDC integration

**Test sequence:**

1. Start a clean PostgreSQL source database with logical replication enabled.
2. Apply source migrations and load the smoke fixture.
3. Start Kafka and Kafka Connect.
4. Register the Debezium connector using the documented publication/slot configuration.
5. Wait for connector task state and snapshot completion evidence.
6. Verify all seven table topics contain snapshot `r` events.
7. Execute one insert, one update, and one controlled delete for designated fixture records.
8. Verify emitted operation, key, source table, source position, and before/after images where available.
9. Restart connector services with persistent volumes and verify resume behavior.

**Pass condition:** every committed test operation can be identified in the corresponding topic with the expected business key and operation. The test must not infer success from connector HTTP status alone.

### 9.2 CDC to Bronze integration

**Test sequence:**

1. Start the Bronze writer with auto-commit disabled.
2. Produce/observe snapshot and change events through the real connector.
3. Allow the writer to form bounded topic-partition batches.
4. Inspect the persisted JSONL/GZIP objects in MinIO.
5. Validate manifests, object checksums, counts, topic/partition, and offset ranges.
6. Inspect Kafka committed offsets after manifest durability.
7. Verify tombstone wrappers are present where emitted and retain the Kafka key/coordinates.

**Pass condition:** each acknowledged offset is covered by durable manifest-backed Bronze data. Duplicate raw delivery is permitted after failure; missing committed source changes are not.

### 9.3 Bronze to Silver integration

**Test sequence:**

1. Create a known Bronze manifest set from the smoke fixture.
2. Run manifest discovery and validation.
3. Freeze the exact manifest URI/checksum list for the test run.
4. Execute the Spark normalization and Silver merge jobs.
5. Query all seven Silver current-state tables and `customer_history`.
6. Compare expected rows, delete markers, technical metadata, and SCD2 intervals.
7. Run the same frozen input a second time.
8. Compare resulting logical table contents before and after replay.

**Pass condition:** replay does not change the expected business state or create duplicate SCD2 versions/movements.

### 9.4 Silver to Gold integration

- Build the Gold facts and dimensions from a known Silver state.
- Validate documented grains and foreign-key/dimension lookups.
- Recompute daily sales and payment performance aggregates.
- Compare Gold aggregate values with independently computed expected SQL/Python results from the fixture.
- Verify currency groups remain isolated.
- Apply a later order/payment/customer change and verify only the affected output grain is updated or recomputed according to the processing contract.

### 9.5 Full local end-to-end integration

The full local acceptance flow is:

```mermaid
flowchart TD
    A[Start Docker Compose services] --> B[Apply migrations]
    B --> C[Seed smoke dataset]
    C --> D[Start Debezium snapshot]
    D --> E[Verify seven Kafka topics]
    E --> F[Start Bronze writer]
    F --> G[Run transactional scenarios]
    G --> H[Verify Bronze objects and manifests]
    H --> I[Run Airflow processing DAG]
    I --> J[Validate Silver Iceberg tables]
    J --> K[Validate SCD2 and inventory movements]
    K --> L[Build Gold facts and aggregates]
    L --> M[Run quality and reconciliation checks]
    M --> N[Replay same input manifests]
    N --> O[Assert unchanged logical results]
```

**Pass condition:** the test can trace a generated PostgreSQL transaction to its Kafka record, Bronze event, manifest, Silver result, and relevant Gold result.

## 10. Data quality and reconciliation tests

Quality tests are not advisory for critical correctness rules. A critical failure must block the processing success marker and must be visible in run metadata.

### 10.1 Source data checks

| ID | Check | Expected result |
|---|---|---|
| DQ-SRC-001 | Source primary keys | No null or duplicate primary keys |
| DQ-SRC-002 | Foreign-key integrity | No invalid relationships in generated fixtures |
| DQ-SRC-003 | Order totals | `order_total = subtotal + tax + shipping - discount` within documented decimal semantics |
| DQ-SRC-004 | Order-item totals | Line totals follow the source calculation rule |
| DQ-SRC-005 | Payment/refund bounds | Refund amounts and payment states obey database rules |
| DQ-SRC-006 | Inventory bounds | Quantity/reservation rules are respected |
| DQ-SRC-007 | Currency | Monetary rows include a currency code |
| DQ-SRC-008 | Time values | `TIMESTAMPTZ` values are valid and handled in UTC |

### 10.2 Bronze checks

| ID | Check | Expected result |
|---|---|---|
| DQ-BRZ-001 | Object/manifest relation | Every processable data object has a valid manifest |
| DQ-BRZ-002 | Byte integrity | Stored object size and SHA-256 match manifest |
| DQ-BRZ-003 | Record count | Manifest count matches decoded wrapper records, including tombstones |
| DQ-BRZ-004 | Event identity | Event identity matches topic/partition/offset contract |
| DQ-BRZ-005 | Raw preservation | Original Debezium payload and transport metadata are retained |
| DQ-BRZ-006 | Offset coverage | Persisted offset ranges match actual records; non-contiguous offsets are not treated as dense |
| DQ-BRZ-007 | Immutability | Existing object content is not silently overwritten |

### 10.3 Silver checks

| ID | Check | Expected result |
|---|---|---|
| DQ-SIL-001 | Business keys | No null business keys |
| DQ-SIL-002 | Current-state uniqueness | At most one row per source key in each current table |
| DQ-SIL-003 | Decimal types | Monetary values use documented precision/scale |
| DQ-SIL-004 | Order arithmetic | Source order arithmetic is preserved |
| DQ-SIL-005 | Payment/refund validity | Payment and refund constraints hold |
| DQ-SIL-006 | Inventory bounds | Inventory quantities obey source business rules |
| DQ-SIL-007 | Event ordering | Stale events do not overwrite newer state |
| DQ-SIL-008 | Delete handling | Delete results in the documented logical delete state |
| DQ-SIL-009 | Event replay | Repeated event has no additional business effect |
| DQ-SIL-010 | SCD2 current row | Exactly one current SCD2 row for each customer with history |
| DQ-SIL-011 | SCD2 interval validity | No overlapping or invalid validity intervals |
| DQ-SIL-012 | Inventory movement | Movement delta equals source before/after difference |
| DQ-SIL-013 | Source relationships | No unexplained orphan relationships after all relevant inputs are available |

### 10.4 Gold checks

| ID | Check | Expected result |
|---|---|---|
| DQ-GLD-001 | Fact grain uniqueness | Each fact contains one row per documented logical grain |
| DQ-GLD-002 | Customer dimension lookup | Each qualifying order resolves to the correct customer version |
| DQ-GLD-003 | Product dimension lookup | Qualifying order items resolve to a valid product dimension record |
| DQ-GLD-004 | Inventory movement identity | One movement row per event identity |
| DQ-GLD-005 | Daily sales reconciliation | Aggregate matches qualifying fact-order records by date and currency |
| DQ-GLD-006 | Payment reconciliation | Aggregate matches payment facts by documented dimensions |
| DQ-GLD-007 | Currency isolation | Different currencies are never summed together without a conversion policy |
| DQ-GLD-008 | Delete semantics | Deleted entities are excluded/included according to documented metric definitions |

### 10.5 Reconciliation method

Use independent calculations for expected values. Do not use the same transformation function as both implementation and oracle.

For the smoke fixture:

1. Query source PostgreSQL rows and compute expected counts/sums independently.
2. Query Silver and Gold Iceberg tables.
3. Compare counts by entity and bounded test time range.
4. Compare deterministic numeric aggregates by date, status, and currency.
5. Compare a sample of individual business keys and source-event identities.
6. Record discrepancies and fail on critical mismatches.

A source/target count mismatch is not automatically a defect when deletes, tombstones, filters, or snapshot boundaries explain it. The reconciliation test must compare the same declared scope and account for those semantics.

## 11. Replay, ordering, and idempotency test matrix

| ID | Scenario | Injection/setup | Required result |
|---|---|---|---|
| REPLAY-001 | Same Kafka record delivered twice | Duplicate identical topic/partition/offset wrapper | One logical business effect |
| REPLAY-002 | Same manifest processed twice | Run identical frozen manifest list twice | No logical table changes on second run |
| REPLAY-003 | Batch boundary changes | Same records arrive in different raw batches | Deduplication remains based on event identity, not batch ID |
| REPLAY-004 | Conflicting duplicate identity | Same event ID carries different payload | Critical failure/quarantine; never select arbitrarily |
| REPLAY-005 | Newer then older event | Supply stale source position after latest state | Latest valid state remains unchanged |
| REPLAY-006 | Same-key Kafka ordering | Two updates for one key in same partition | Target follows source/partition order |
| REPLAY-007 | Cross-topic transaction | Order plus order items emitted on distinct topics | No assumption of global ordering; bounded processing/reconciliation handles dependency timing |
| REPLAY-008 | Customer tracked update replay | Replay one SCD2-producing event | No duplicate version; one current version remains |
| REPLAY-009 | Customer non-tracked update | Change non-SCD2 attribute | Current state updates without creating a history version |
| REPLAY-010 | Inventory event replay | Reapply same inventory update | One movement row per event identity |
| REPLAY-011 | Connector reset/new offsets | Simulate republishing same source change with different Kafka coordinates | Event-ID-only dedupe limitation is detected; documented controlled rebuild/reconciliation path required |
| REPLAY-012 | Gold aggregate replay | Re-run fact/aggregate stage | Same logical totals at the documented grain |

## 12. Failure-injection and recovery tests

Failure tests are mandatory for the MVP's reliability claims. Use controlled failpoints or terminate processes at explicit stages. Record test-run ID, injection point, source operations, last Kafka offsets, manifest IDs, Iceberg snapshots, and post-recovery reconciliation output.

### 12.1 Bronze writer failures

| ID | Failure point | Expected behavior | Recovery assertion |
|---|---|---|---|
| FI-BRZ-001 | Stop writer before data upload | No offset commit for affected records | Restart consumes uncommitted records |
| FI-BRZ-002 | Object-store upload fails | Batch is not marked durable | Kafka offsets remain behind failed records |
| FI-BRZ-003 | Stop after object upload, before manifest | Orphan object is not processable; offsets uncommitted | Retry writes/validates object and publishes a valid manifest |
| FI-BRZ-004 | Stop after manifest, before Kafka commit | Manifest-backed data exists; offsets may replay | Duplicate raw delivery is acceptable; downstream result remains correct |
| FI-BRZ-005 | Checksum mismatch | Discovery rejects object | No Spark table writes or success marker |
| FI-BRZ-006 | Earlier offset fails while later offset is processed | No commit past the unpersisted earlier offset | Restart safely reprocesses the required range |
| FI-BRZ-007 | Existing immutable object differs | Writer fails safely | No silent overwrite; operator-visible diagnostic |

### 12.2 CDC and infrastructure failures

| ID | Failure point | Expected behavior | Recovery assertion |
|---|---|---|---|
| FI-CDC-001 | Restart Kafka Connect with persistent state | Connector resumes from persisted offset/slot | No unexpected new snapshot or silent gap |
| FI-CDC-002 | Stop Kafka broker briefly | Producer/connector reports retry/failure visibly | Connector resumes and expected source changes arrive |
| FI-CDC-003 | Stop PostgreSQL briefly | Connector reports unavailable source | Resume after database recovery; verify source position continuity |
| FI-CDC-004 | Replication slot lag grows | Metric/diagnostic shows lag | Recovery/runbook explains WAL retention and slot cleanup risk |
| FI-CDC-005 | Connector configuration invalid | Task enters visible failed state | Test fails with actionable error; HTTP registration is not treated as success |

### 12.3 Processing and Iceberg failures

| ID | Failure point | Expected behavior | Recovery assertion |
|---|---|---|---|
| FI-SPK-001 | Spark fails before any Iceberg commit | No success marker | Retry same frozen inputs |
| FI-SPK-002 | Failure after one Silver table commits | Run remains incomplete | Retry is idempotent and reconciles committed table state |
| FI-SPK-003 | Failure between SCD2 close and insert operations | Potential intermediate state is detected | Rerun deterministically repairs version/current-row invariant |
| FI-SPK-004 | Failure after fact commit, before aggregate commit | Run remains incomplete | Recompute affected aggregate from authoritative Gold facts |
| FI-SPK-005 | Failure after all table commits, before success marker | Batch appears incomplete | Verify snapshots/quality and rerun safely before marking success |
| FI-SPK-006 | Catalog unavailable | Job fails without false success | Retry after catalog recovery; inspect commit state |
| FI-SPK-007 | Object missing or malformed | Validation blocks processing | Quarantine/report; no silent skip of critical input |
| FI-SPK-008 | Two concurrent writers | Second run waits or fails fast | No uncontrolled conflicting MERGE operations |

### 12.4 Airflow failures

- Kill a task after it claims a manifest set; verify lease recovery is safe.
- Force a transient infrastructure exception; verify configured retries occur.
- Force a deterministic data-quality failure; verify it is not treated as a transient success.
- Verify downstream tasks do not run after a critical upstream failure.
- Verify a failed DAG run never emits a success marker.
- Verify manual replay uses the same frozen manifest list and processing contract version.

### 12.5 Recovery evidence

For every failure scenario, retain:

- Test ID and test-run ID.
- Exact source operation and primary key.
- Kafka topic/partition/offset range.
- Bronze object and manifest IDs/checksums.
- Last committed Kafka offset per affected partition.
- Iceberg table names and snapshot IDs before/after.
- Airflow DAG/run/task states.
- Reconciliation result before and after recovery.
- Whether duplicate raw records appeared and why that is acceptable under at-least-once semantics.

## 13. Schema evolution and compatibility tests

### 13.1 Supported change tests

- Add a nullable column to a source table through a reviewed migration.
- Verify the Debezium payload exposes the new field as expected.
- Verify Bronze preserves the raw envelope without schema loss.
- Verify normalizer and Spark schema handling follow the declared compatibility policy.
- Verify existing rows and new rows remain queryable.
- Verify schema versions are recorded and the change is visible in logs/metadata.

### 13.2 Unsupported change tests

- Rename or drop a required source column.
- Change a primary-key type or field.
- Change a monetary decimal precision/scale incompatibly.
- Send an unknown table or operation.
- Send an unsupported manifest or canonical event version.

Expected result: fail or quarantine visibly according to severity policy. Do not silently cast to an incorrect type, drop a field, or publish a false success marker.

### 13.3 Backward-compatibility policy

- Bronze raw events are immutable and must remain readable by a compatible normalizer or explicit migration path.
- Canonical event schema and manifest format are versioned.
- Processing contract changes are recorded with the run and success marker.
- Golden fixtures are updated only after a reviewed schema change and expected output review.
- Breaking source changes require migration and coordinated connector/consumer validation.

## 14. Performance and scale testing

Performance results must include hardware/runtime configuration and must not be generalized beyond the test environment.

### 14.1 Workload profiles

| Profile | Workload | Purpose |
|---|---|---|
| Smoke | Small deterministic seed and a handful of CDC operations | Functional health and fast feedback |
| Baseline | PRD baseline dataset (approximately 119,500+ source rows) | Portfolio demonstration and end-to-end timing |
| Benchmark | User-configured row counts and change rate | Scaling behavior and bottleneck discovery |

Do not commit to a production SLA before measuring. The PRD's processing-latency value, if configured, is a local demonstration target and must be labeled accordingly.

### 14.2 Metrics to collect

**Ingestion**

- Source transaction operations per second generated.
- Debezium connector/task status.
- PostgreSQL replication slot lag and retained WAL size.
- Kafka records per second by topic/partition.
- Kafka consumer lag by topic/partition.
- Bronze events/second, batches written, bytes written, and write duration.
- Manifest publication delay and batch size distribution.

**Processing**

- Manifests and records selected/read/normalized/quarantined.
- Deduplication count and stale-event count.
- Spark job duration, executor/task failures, shuffle read/write, spill, and peak memory where available.
- Iceberg files created, bytes written, commit duration, and snapshot count.
- Silver/Gold rows inserted, updated, and deleted/marked deleted.
- Quality-check and reconciliation duration.

**Resource usage**

- CPU, memory, disk, and container resource limits locally.
- S3 bytes stored and request activity for AWS runs.
- Glue run duration and worker configuration.
- Athena scanned bytes and query execution time.

### 14.3 Benchmark scenarios

1. Initial snapshot of the baseline seed profile.
2. Steady CDC workload at a documented transaction rate.
3. Burst workload with a short higher operation rate.
4. High-update workload concentrated on a small set of business keys.
5. Broad-key workload distributed across many customers/orders.
6. Larger input batch to observe Spark shuffle and file sizing.
7. Reprocessing the same input manifests.
8. Incremental processing after an idle period.

### 14.4 Performance acceptance

For the first release, acceptance is based on reproducible measurement rather than an invented universal throughput number:

- Baseline profile completes end-to-end on the documented developer environment.
- No unbounded memory growth is observed during the benchmark run.
- Batch and file sizing are configurable and reported.
- Processing is incremental for the tested input range.
- Replaying an already processed input remains correct and does not produce duplicate business state.
- Performance report records machine/container specifications, dependency versions, dataset profile, operation rate, duration, and resource metrics.
- Any target latency is compared with observed p50/p95 values and is explicitly scoped to the tested environment.

## 15. AWS acceptance test strategy

AWS tests are manual or approval-gated and must use a dedicated project bucket/prefix, least-privilege identity, and bounded data volume.

### 15.1 AWS test prerequisites

- Terraform plan is reviewed before apply.
- S3 bucket and prefixes are dedicated to this project/test run.
- IAM role/user has only required S3, Glue, Glue Data Catalog, CloudWatch, and Athena permissions.
- Glue job uses pinned compatible Spark/Iceberg configuration.
- Glue Data Catalog database and table namespaces are configured.
- Athena workgroup has an explicit query-results location separate from Bronze and Iceberg table storage.
- AWS region, account, resource names, and estimated cost are recorded.

### 15.2 AWS acceptance cases

| ID | Test | Expected result |
|---|---|---|
| AWS-001 | Upload Bronze object and manifest to S3 | Object/manifest contract and checksum remain valid |
| AWS-002 | Glue job reads Bronze manifest inputs | Job reads only the frozen valid input set |
| AWS-003 | Create/update Iceberg Silver tables | Glue Data Catalog exposes correct schema and table metadata |
| AWS-004 | Create/update Gold tables | Facts/dimensions/aggregates are queryable |
| AWS-005 | Athena schema discovery | Athena resolves Glue-registered Iceberg tables |
| AWS-006 | Athena analytical queries | Documented daily sales/payment queries return expected fixture results |
| AWS-007 | S3 permissions | Job can write required prefixes and is denied unrelated bucket access |
| AWS-008 | Encryption/configuration | Required encryption and public-access-block settings are enabled |
| AWS-009 | Failure visibility | Glue failure is visible in job state/logs and does not create success marker |
| AWS-010 | Cloud cleanup | Terraform destroy/cleanup removes only declared temporary resources; persistent artifacts are handled deliberately |

### 15.3 AWS evidence

Capture the AWS region (not credentials), Glue job run ID, Glue job configuration, Data Catalog table names/schemas, Athena query IDs/results, S3 object/manifest samples, CloudWatch log references, test result, and resource cleanup status.

Never publish AWS account IDs, access keys, secret values, personally identifying source data, or unrestricted bucket URLs in public repository evidence.

## 16. Security and privacy tests

- Verify test data is synthetic and does not contain real customer personal information.
- Verify the optional Olist dataset is not loaded by default; if used, licensing/provenance and any privacy suitability review are documented.
- Verify secrets are supplied through environment/secret mechanisms and not committed to Git.
- Run secret scanning on pull requests.
- Verify application logs redact credentials, tokens, connection strings, and sensitive fields.
- Verify local admin UIs are not publicly bound by default.
- Verify AWS S3 public-access block, encryption, and least-privilege policies.
- Verify the application cannot access unrelated S3 buckets or Glue resources in a permission test where practical.
- Verify Terraform state does not expose secret values unnecessarily and is stored according to deployment policy.
- Verify test reports and fixtures contain only synthetic identities.

## 17. CI/CD test gates

### 17.1 Pull request gate

Every pull request must run:

1. Formatting and lint checks.
2. Static/type checks selected by the repository.
3. Python unit tests.
4. SQL/schema static checks and migration validation where configured.
5. Docker Compose configuration validation.
6. Terraform formatting and validation for infrastructure changes.
7. Secret scanning and dependency checks using configured tools.
8. Build checks for project-owned container images.

No paid AWS deployment is triggered automatically on a normal pull request.

### 17.2 Main branch gate

In addition to pull request checks:

- Run the smoke integration profile against ephemeral Docker services.
- Run the Bronze writer and processing component tests.
- Run a bounded local end-to-end CDC test on the critical path.
- Store machine-readable test reports and logs as build artifacts.

### 17.3 Scheduled/release-candidate gate

- Run the baseline dataset integration test.
- Run the complete failure-injection suite.
- Run schema compatibility tests.
- Run local performance measurements.
- Run AWS acceptance tests only through a protected/manual workflow.
- Verify all temporary AWS resources are destroyed or explicitly retained with owner and cost justification.

### 17.4 Release blocking rules

A release is blocked by any of the following:

- Any P0 unit/integration/E2E test failure.
- Missing or invalid Bronze manifest for acknowledged offsets in a test scenario.
- Silent loss of a committed PostgreSQL change in the tested recovery window.
- Duplicate current-state business rows or duplicate SCD2 versions after replay.
- Stale event overwriting newer current state.
- Broken customer SCD2 interval/current-row invariants.
- Inventory movement identity/delta mismatch.
- Critical source-to-Gold reconciliation mismatch.
- False success marker after a failed/partial processing run.
- Secret exposure or public access to project data/admin interfaces.

Warnings must be reviewed and documented, but they do not automatically block release unless classified as critical by the corresponding quality policy.

## 18. Test execution commands and proposed repository layout

The following commands are the recommended interface. They should be implemented in `Makefile`, task runner, or project scripts during development. Until implemented, they are conventions, not existing commands.

```bash
# Fast checks
make lint
make typecheck
make test-unit

# Component tests
make test-component

# Start isolated local dependencies
make infra-up
make test-integration

# Full local CDC -> Bronze -> Iceberg -> Gold flow
make test-e2e

# Failure injection (run only against isolated test environment)
make test-resilience

# Baseline and performance profile
make test-baseline
make benchmark

# AWS acceptance (requires explicit AWS configuration/approval)
make test-aws

# Tear down ephemeral local test dependencies
make infra-down
```

Suggested test layout:

```text
tests/
├── conftest.py
├── unit/
│   ├── test_seed_generator.py
│   ├── test_transaction_simulator.py
│   ├── test_event_identity.py
│   ├── test_bronze_serialization.py
│   ├── test_manifest.py
│   ├── test_cdc_normalizer.py
│   ├── test_silver_merges.py
│   ├── test_customer_scd2.py
│   ├── test_inventory_movements.py
│   └── test_gold_models.py
├── component/
│   ├── test_postgres_source.py
│   ├── test_debezium_config.py
│   ├── test_bronze_writer.py
│   ├── test_manifest_discovery.py
│   ├── test_spark_iceberg.py
│   └── test_airflow_dag.py
├── integration/
│   ├── test_postgres_to_kafka.py
│   ├── test_kafka_to_bronze.py
│   ├── test_bronze_to_silver.py
│   ├── test_silver_to_gold.py
│   └── test_local_e2e.py
├── resilience/
│   ├── test_bronze_writer_failures.py
│   ├── test_connector_restarts.py
│   ├── test_processing_partial_commits.py
│   └── test_airflow_retries.py
├── aws/
│   ├── test_s3_bronze.py
│   ├── test_glue_iceberg.py
│   └── test_athena_queries.py
├── performance/
│   ├── test_seed_benchmark.py
│   ├── test_ingestion_throughput.py
│   └── test_spark_processing.py
└── fixtures/
    ├── source/
    ├── debezium/
    ├── bronze/
    ├── manifests/
    └── expected/
        ├── silver/
        ├── customer_history/
        └── gold/
```

## 19. Test IDs and requirements traceability

The following mapping ties major PRD requirements to the test suites in this document. Individual test cases should retain their stable IDs when implemented.

| PRD requirements | Test coverage |
|---|---|
| FR-001 to FR-003 — PostgreSQL schema and seed data | UT-DATA-001–008; PostgreSQL source component tests; DQ-SRC |
| FR-004 to FR-005 — Transaction simulator and workload profiles | UT-SIM-001–007; canonical fixture scenarios; benchmark profiles |
| FR-006 to FR-012 — Debezium, Kafka, CDC operations, keys, ordering | UT-CDC; Kafka/Debezium component tests; CDC integration; REPLAY-005–007; FI-CDC |
| FR-013 to FR-018 — Bronze storage, manifests, offsets, immutable objects | UT-BRZ; Bronze component/integration tests; DQ-BRZ; FI-BRZ |
| FR-019 to FR-027 — Spark, normalization, incremental Silver, Iceberg, schema evolution | UT-SIL; Spark/Iceberg component tests; Bronze-to-Silver integration; schema compatibility; FI-SPK |
| FR-028 to FR-033 — Gold models, query access, Athena | UT-GOLD; Silver-to-Gold integration; DQ-GLD; AWS-005–006 |
| FR-034 to FR-040 — Airflow, quality, reconciliation, freshness | Airflow component tests; DQ suites; reconciliation; Airflow failure tests |
| FR-041 to FR-045 — Logs, metrics, replication/consumer monitoring, runbook | Observability assertions in integration/resilience/AWS tests; operational evidence review |
| FR-046 to FR-051 — Docker, configuration, automation, Terraform, docs | CI/CD gates; deployment tests; security tests; documentation review |

## 20. Definition of test completion

A feature is considered tested only when:

- Its acceptance criteria have at least one automated test or a documented manual verification where automation is not practical.
- Positive and negative behavior are covered.
- Relevant retry/replay behavior is covered for stateful components.
- Expected output is asserted; merely checking that a process exits successfully is insufficient.
- Test results are reproducible from documented commands and fixtures.
- Logs and failure messages are useful without revealing secrets.
- New tests run in the appropriate CI gate.
- Parent documentation is updated when a test reveals a changed contract or design decision.

The project is ready for a portfolio demonstration when the local end-to-end flow, required resilience tests, quality/reconciliation checks, and a bounded AWS acceptance run all pass, with evidence recorded.

## 21. Known limitations and test interpretation

- At-least-once delivery permits duplicate raw Bronze records. Correctness is judged by no duplicate business effect downstream, not by the absence of duplicate raw objects.
- Kafka ordering is per partition; there is no global order across topics/partitions.
- Initial snapshot data does not reconstruct changes made before CDC capture began.
- A connector reset may republish the same logical source change at a new Kafka offset. The Bronze `event_id` alone will then differ; the documented rebuild/source-position reconciliation path must be used.
- Iceberg atomicity applies to an individual table commit, not a multi-table transaction covering all Silver and Gold outputs.
- Local MinIO/HadoopCatalog behavior is not a substitute for AWS Glue/S3/Athena acceptance tests.
- Single-node local Kafka does not prove broker high availability.
- Performance results are environment-specific and must include machine/runtime configuration.
- AWS acceptance tests incur charges and must be bounded, monitored, and cleaned up.

## 22. Related documents and ownership boundaries

| Document | Owns | This testing document validates |
|---|---|---|
| `PRD.md` | Product scope, requirements, success criteria | Requirement coverage and acceptance gates |
| `ARCHITECTURE.md` | Component boundaries, flows, and design decisions | End-to-end contracts and failure behavior |
| `DATABASE_DESIGN.md` | Source schema, CDC contract, Silver/Gold logical model | Constraints, keys, type rules, and data correctness |
| `INGESTION_PIPELINE.md` | Seed load, Debezium, Kafka, Bronze writer, manifests, offset protocol | Snapshot/CDC behavior, storage durability, and offset safety |
| `PROCESSING_PIPELINE.md` | Bronze normalization, Silver/Gold transformations, Iceberg and Airflow processing | Transformation correctness, idempotency, SCD2, replay, and recovery |
| `DEPLOYMENT.md` | Local/AWS deployment, Terraform, security, cleanup | Environment reproducibility and cloud acceptance |
| `FAILURE_RECOVERY.md` | Incident workflow, component recovery, replay/rebuild | FR-* recovery procedures and evidence expectations |
| `TESTING_STRATEGY.md` | Cross-cutting test levels, cases, gates, evidence | Owns the test plan and traceability |

### Ownership rule

Detailed component behavior remains in its owning technical document. This file is the cross-project testing contract; it defines what must be verified, not a second implementation specification for every service.

---

## Appendix A — Release checklist

### Before a release candidate

- [ ] Unit, lint, and type checks pass.
- [ ] Source migrations apply cleanly.
- [ ] Smoke seed profile is deterministic and referentially valid.
- [ ] Debezium snapshot covers all seven source tables.
- [ ] Insert, update, delete, and tombstone handling pass.
- [ ] Bronze objects and manifests pass integrity validation.
- [ ] Kafka offset commit safety tests pass.
- [ ] Silver current-state and delete semantics pass.
- [ ] Customer SCD2 invariants and replay tests pass.
- [ ] Inventory movement identity and delta tests pass.
- [ ] Gold fact-grain and aggregate reconciliation pass.
- [ ] Airflow retry, concurrency, and success-marker tests pass.
- [ ] Required failure-injection tests pass.
- [ ] Security and secret-scanning checks pass.
- [ ] Test evidence is retained and linked from the release notes.

### Before publishing portfolio evidence

- [ ] Use synthetic data only.
- [ ] Show a traceable example from PostgreSQL transaction to Athena query result.
- [ ] Include a failure/recovery demonstration.
- [ ] Publish benchmark numbers with machine/runtime context.
- [ ] Disclose at-least-once semantics and local environment limitations.
- [ ] Remove credentials, account identifiers, private endpoints, and sensitive logs from screenshots.
- [ ] Confirm temporary AWS resources are destroyed or intentionally retained with cost awareness.
