# Product Requirements Document (PRD)

## Real-Time E-commerce CDC Lakehouse

| Document field | Value |
|---|---|
| Status | Draft for implementation |
| Version | 1.1 |
| Last updated | 30 November 2026 |
| Product type | Portfolio-grade Data Engineering platform |
| Primary audience | Data Engineering hiring teams and technical interviewers |
| Target role level | Data Engineer I / Associate Data Engineer / 1–3 years |
| Primary cloud | Amazon Web Services (AWS) |

---

## 1. Executive summary

The Real-Time E-commerce CDC Lakehouse is a portfolio project that demonstrates how to capture changes from an operational PostgreSQL database, transport those changes through a streaming platform, store an immutable raw history in an object store, and transform the data into reliable analytical tables.

The platform will use **PostgreSQL, Debezium, Apache Kafka, Amazon S3, PySpark, Apache Iceberg, AWS Glue Data Catalog, Amazon Athena, and Apache Airflow**. The initial development environment will run locally using Docker Compose and an S3-compatible storage service where practical. AWS resources will be used selectively for cloud integration and demonstrable deployment evidence.

The project is not intended to be a full commercial e-commerce application. It is a data platform with a realistic transactional source, repeatable data generation, recoverable CDC ingestion, governed analytical datasets, data quality checks, orchestration, and operational monitoring.

The central engineering problem is to make analytical data current and trustworthy without repeatedly extracting the entire operational database.

## 2. Problem statement

E-commerce businesses generate continuous changes across customers, products, orders, payments, and inventory. A traditional full-refresh ETL process can be expensive, slow, and disruptive as data volume grows. Direct analytical queries against the transactional database can also compete with customer-facing workloads.

The project will demonstrate a more robust pattern:

1. Capture database inserts, updates, and deletes from PostgreSQL's write-ahead log (WAL) using Change Data Capture (CDC).
2. Publish change events to Kafka.
3. Persist raw events to an immutable Bronze layer in S3.
4. Process new events incrementally with PySpark.
5. Maintain queryable Silver and Gold tables in Apache Iceberg.
6. Orchestrate processing, validate data, and expose operational health.
7. Query the resulting datasets with Athena without placing analytical load on PostgreSQL.

## 3. Product vision

Deliver a reproducible, observable, and fault-tolerant data platform that demonstrates the end-to-end responsibilities of a junior-to-mid-level Data Engineer working with CDC, streaming ingestion, AWS, Spark, and a lakehouse.

A reviewer should be able to clone the repository, start the local environment, generate source changes, observe those changes flow through the platform, run the transformations, query the resulting analytical tables, and inspect how the system behaves when a component fails.

## 4. Goals and non-goals

### 4.1 Goals

- Demonstrate an initial snapshot followed by ongoing CDC from PostgreSQL.
- Capture inserts, updates, and deletes for the selected business entities.
- Persist raw source events in S3 in a replayable format.
- Build incremental PySpark transformations rather than relying only on full-table reloads.
- Create Iceberg Silver and Gold tables with a catalog that supports SQL discovery.
- Demonstrate deduplication, idempotent processing, schema-change handling, and recovery from failures.
- Implement dimensional modelling, including at least one Slowly Changing Dimension Type 2 (SCD Type 2) table.
- Orchestrate processing and quality checks with Airflow.
- Make pipeline health, data freshness, processed volume, and failures visible.
- Provide reproducible setup instructions, architecture documentation, automated tests, and a short demonstration.
- Keep development and demonstration costs low by running most components locally and creating cloud resources only when needed.

### 4.2 Non-goals

The initial release will not:

- Build a customer-facing e-commerce website, checkout flow, or mobile application.
- Process real customer or payment-card data. All source data will be synthetic.
- Implement payment authorization, fraud detection, or financial settlement.
- Guarantee exactly-once delivery across PostgreSQL, Kafka, S3, Spark, and Iceberg. The design will use at-least-once delivery with deterministic deduplication and idempotent writes where applicable.
- Provide a continuously available, enterprise-scale managed Kafka service.
- Claim production throughput or latency beyond the documented test environment and measured benchmarks.
- Require Kubernetes, a full enterprise data governance suite, or a paid third-party observability product for the MVP.
- Make a BI dashboard a prerequisite. Athena SQL examples and documented analytical use cases are sufficient for the first release.

## 5. Target users and stakeholders

| User / stakeholder | Need | Expected value |
|---|---|---|
| Data Engineer / platform operator | Capture changes, operate pipelines, recover failures, and monitor freshness | Demonstrates operational Data Engineering skills |
| Analytics Engineer / data analyst | Query trusted, documented, business-ready datasets | Demonstrates modelling and data quality outcomes |
| Hiring manager / technical interviewer | Verify the candidate's hands-on ability and engineering decisions | Clear evidence of relevant job skills |
| Project maintainer | Run the project locally, test changes, and control cloud costs | Reproducible development and maintenance |

## 6. Scope and release plan

### 6.1 MVP scope

The MVP must deliver the complete core path:

**PostgreSQL → Debezium → Kafka → Bronze storage → PySpark → Iceberg Silver/Gold → Athena-compatible queries**

It must also include Airflow orchestration, automated quality checks, tests, logs, and documentation. The initial MVP can run locally, with AWS deployment treated as a controlled integration milestone.

### 6.2 In-scope capabilities

- Python Faker-based synthetic transactional data generation and configurable workload profiles.
- PostgreSQL source schema, repeatable historical seed load, and transaction simulator.
- Debezium PostgreSQL connector with snapshot and streaming capture.
- Kafka topics for selected source tables.
- Durable Bronze event writer to S3 (local S3-compatible storage in development; AWS S3 in cloud deployment).
- Event metadata normalization and deduplication.
- PySpark transformations into Iceberg tables.
- Bronze, Silver, and Gold logical data layers.
- Glue Data Catalog integration in AWS deployment.
- Airflow DAGs for processing and validation.
- Data quality and reconciliation checks.
- Structured logs and operational metrics.
- Docker Compose development environment.
- Terraform for the selected AWS resources.
- CI checks and technical documentation.

### 6.3 Out of scope for MVP

- Multi-region disaster recovery.
- Multi-tenant access control and enterprise-wide governance.
- Streaming joins across many high-volume topics.
- A custom web UI for pipeline management.
- Advanced ML forecasting or recommendation models.
- A managed Kafka cluster that runs continuously.

### 6.4 Future extensions

- Databricks deployment of the same Spark transformations.
- dbt models for warehouse-style transformations, where appropriate.
- Schema Registry and compatibility enforcement.
- Streaming processing with Spark Structured Streaming or Apache Flink.
- Data lineage with OpenLineage.
- Data contracts and automated schema-change policies.
- More advanced anomaly detection for volume and freshness.
- Optional Redshift serving layer.

## 7. Primary user journeys

### Journey A — Start and verify the platform

1. A developer clones the repository and copies the example environment file.
2. The developer starts the required containers using Docker Compose.
3. The database schema is created and the Python Faker seed generator loads the initial historical dataset into PostgreSQL.
4. The Debezium connector is registered after seeding and completes its initial snapshot of the existing rows.
5. The Python transaction simulator performs new business transactions against PostgreSQL; Debezium captures these committed changes from the WAL.
6. The developer verifies that Kafka topics receive snapshot and ongoing change events.
7. The Bronze writer persists events to the configured object store.
8. The developer runs the processing workflow and queries the resulting tables.

**Success:** A new developer can follow the README and verify the complete local data flow without manual edits to application code.

### Journey B — Capture and query a business change

1. The Python transaction simulator (or a documented SQL test transaction) inserts, updates, or deletes a customer, product, order, payment, or inventory record in PostgreSQL.
2. PostgreSQL commits the transaction; Debezium captures the change from the WAL and publishes the event to the relevant Kafka topic. The simulator never writes directly to Kafka.
3. The Bronze writer stores the event with source metadata and ingestion metadata.
4. The next processing run applies the change to the appropriate Iceberg table.
5. The Gold dataset reflects the change according to the documented processing-latency target.
6. The analyst runs a documented Athena query or its local equivalent.

**Success:** The change is traceable from source to analytical output, and reprocessing does not create an incorrect duplicate business record.

### Journey C — Recover after a failure

1. A pipeline task or Bronze writer is deliberately stopped during a test.
2. The system retains enough source position or consumer progress information to resume safely.
3. The task is restarted or retried.
4. Any repeated delivery is handled by deterministic deduplication or idempotent processing.
5. A reconciliation check confirms that the target data is consistent with the source state for the test case.

**Success:** The platform recovers without silently losing a committed source change. The documented delivery semantics and any limitations are explicit.

## 8. Functional requirements

Priority definitions: **P0 = required for MVP; P1 = required for a strong portfolio release; P2 = future enhancement.**

### 8.1 Source database and data generation

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-001 | P0 | Provide a PostgreSQL source database. | The database starts from the documented Docker Compose configuration and health checks pass. |
| FR-002 | P0 | Model customers, sellers, products, orders, order items, payments, and inventory. | Tables have primary keys, appropriate data types, relationships, and documented constraints. Products must reference sellers where applicable. |
| FR-003 | P0 | Provide repeatable initial historical data generation using Python Faker and load it into PostgreSQL. | A developer can generate a configurable, deterministic seed dataset using a supplied seed value and load it without uncontrolled duplicate seed records. The default profile and table-level row targets are documented. |
| FR-004 | P0 | Provide a Python transaction simulator that performs inserts, updates, and controlled deletes against PostgreSQL. | A developer can run configurable business transactions, identify the affected records, and verify that Debezium captures the committed changes from the PostgreSQL WAL. The simulator must not publish directly to Kafka. |
| FR-005 | P1 | Include configurable workload profiles. | The generator supports a small development profile and a larger benchmark profile, with parameters documented. |

### 8.2 CDC and Kafka ingestion

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-006 | P0 | Configure Debezium for PostgreSQL CDC. | The connector completes an initial snapshot and subsequently captures committed changes from the WAL. |
| FR-007 | P0 | Publish changes to table-specific Kafka topics. | Topic names, keys, serialization format, and retention settings are documented. |
| FR-008 | P0 | Support create, update, delete, and snapshot-read events. | Automated integration tests verify the expected Debezium operation types and their handling. |
| FR-009 | P0 | Preserve primary-key and source-position metadata. | Each persisted event includes the source table, business key, operation, source position where available, and event timestamp metadata. |
| FR-010 | P1 | Make initial snapshot and ongoing stream processing safe to operate together. | Snapshot records are applied as initial state, and subsequent changes do not overwrite newer state due to an incorrect ordering rule. |
| FR-011 | P1 | Document tombstone and delete-event handling. | Delete semantics are tested and explained; tombstones are not mistaken for ordinary business records. |
| FR-012 | P1 | Define topic partitioning and key strategy. | Events for the same entity key are routed consistently so per-key ordering can be preserved within Kafka's ordering guarantees. |

### 8.3 Bronze storage

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-013 | P0 | Persist raw CDC events to object storage. | Events are written to the configured local S3-compatible store or AWS S3 without requiring changes to transformation code. |
| FR-014 | P0 | Keep the raw event history immutable. | The writer appends event files and does not mutate previously written raw event payloads. |
| FR-015 | P0 | Add ingestion metadata. | Persisted records include ingestion timestamp, topic, partition, offset, and source metadata where available. |
| FR-016 | P0 | Partition raw data by ingestion date and source table. | The path layout is documented and supports incremental discovery without creating a partition per business key. |
| FR-017 | P1 | Make the writer restart-safe. | Kafka offsets are committed only after the corresponding S3 write is durable; a crash between storage and offset commit may replay events, and downstream processing safely handles that replay. |
| FR-018 | P1 | Define file sizing and small-file controls. | The writer buffers events or processing compacts files so normal operation does not create one tiny object per event. |

### 8.4 Silver processing and lakehouse tables

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-019 | P0 | Process Bronze data using PySpark. | A repeatable Spark job reads a bounded set of new Bronze events and produces validated output. |
| FR-020 | P0 | Normalize source CDC envelopes. | Snapshot, create, update, and delete events are mapped to a documented canonical event representation. |
| FR-021 | P0 | Handle duplicate event delivery. | Reprocessing the same input does not create duplicate current-state business records. |
| FR-022 | P0 | Apply changes incrementally. | Processing can identify and apply newly arrived events without requiring a full reload of every source table. |
| FR-023 | P0 | Create Silver Iceberg tables. | Cleaned, typed, deduplicated current-state tables can be queried through the configured catalog. |
| FR-024 | P1 | Implement SCD Type 2 for customer history. | Attribute changes close the previous version and create a new current version with effective timestamps and a current-row indicator. |
| FR-025 | P1 | Handle deletes explicitly. | A source delete is reflected according to a documented policy, such as a soft-delete flag or a tombstone/current-state removal, without silently losing history. |
| FR-026 | P1 | Handle schema changes deliberately. | Additive changes are detected and tested; unsupported or breaking changes fail visibly and are documented rather than silently corrupting data. |
| FR-027 | P1 | Use Apache Iceberg table capabilities. | Tables support atomic commits and documented snapshot/history inspection in the target environment. |

### 8.5 Gold modelling and analytical access

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-028 | P0 | Publish business-ready Gold datasets. | At minimum, daily sales and order metrics can be queried from documented Gold tables or views. |
| FR-029 | P1 | Implement a dimensional model. | The project includes documented fact and dimension tables, grain definitions, keys, and relationships. |
| FR-030 | P1 | Provide customer and product analytical dimensions. | Customer history and product attributes are represented consistently with the chosen SCD policy. |
| FR-031 | P1 | Provide payment and inventory analysis. | Gold datasets support payment outcome and inventory movement use cases. |
| FR-032 | P0 | Provide SQL examples. | The repository includes queries for revenue by day/product, order status, payment success/failure, and inventory movement. |
| FR-033 | P0 | Support query access through Athena in AWS. | The Glue Data Catalog exposes the Iceberg tables and the documented Athena queries execute successfully in the AWS integration environment. |

### 8.6 Orchestration and data quality

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-034 | P0 | Orchestrate processing with Airflow. | A DAG runs the processing and validation stages in the documented dependency order. |
| FR-035 | P0 | Configure retries and failure visibility. | Transient task failures are retried according to configuration; exhausted retries produce a visible failed DAG run. |
| FR-036 | P0 | Validate primary keys and required fields. | Invalid records are counted and routed or quarantined according to the documented policy. |
| FR-037 | P0 | Detect duplicate business keys in current-state tables. | Quality checks fail when unexpected duplicate current records exist. |
| FR-038 | P1 | Validate referential integrity. | Checks detect orphan order items, payments, or inventory references where applicable. |
| FR-039 | P1 | Reconcile source and target state. | A reconciliation job compares counts or deterministic aggregates for a bounded test window and reports discrepancies. |
| FR-040 | P1 | Track freshness and processing volume. | Each run records input range, records read/written, start/end time, and latest processed source position where available. |

### 8.7 Observability and operations

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-041 | P0 | Emit structured application logs. | Logs include component, run identifier, table/topic, status, and error context without exposing secrets. |
| FR-042 | P1 | Track pipeline health metrics. | At minimum, expose event counts, processing duration, failure count, duplicate count, and freshness/lag indicators. |
| FR-043 | P1 | Monitor replication and consumer progress. | The project documents how to inspect PostgreSQL replication-slot lag, Kafka consumer progress, and the latest Bronze ingestion position. |
| FR-044 | P1 | Integrate AWS logs/metrics for cloud runs. | Cloud execution logs and relevant metrics can be inspected in CloudWatch. |
| FR-045 | P1 | Provide an operational runbook. | The runbook covers common connector, Kafka, storage, Spark, catalog, and Airflow failures. |

### 8.8 Developer experience and delivery

| ID | Priority | Requirement | Acceptance criteria |
|---|---|---|---|
| FR-046 | P0 | Provide a Docker-based local environment. | Core local services can be started and stopped using documented commands. |
| FR-047 | P0 | Provide environment-variable configuration. | Secrets and environment-specific values are not hard-coded in source files. |
| FR-048 | P0 | Provide automated tests. | Unit tests run locally and in CI; integration tests cover the critical CDC-to-table flow. |
| FR-049 | P1 | Provide GitHub Actions CI. | CI runs formatting/lint checks, unit tests, and relevant configuration or build validation on pull requests. |
| FR-050 | P1 | Manage selected AWS infrastructure with Terraform. | AWS resources required for the cloud demonstration are declared as code and can be destroyed after use. |
| FR-051 | P0 | Provide complete project documentation. | README, setup guide, architecture diagram, data dictionary, operating notes, test instructions, and known limitations are present. |

## 9. Data requirements and conceptual model

### 9.1 Data source strategy

The MVP will use **PostgreSQL as the single system of record** for the e-commerce source domain. Data will enter PostgreSQL through two controlled paths: an initial historical seed load and an ongoing transaction simulator. Debezium will observe committed database changes through PostgreSQL logical replication/WAL; neither the seed generator nor the transaction simulator will write CDC events directly to Kafka.

#### Primary source and initial historical data

- **Primary source:** A locally hosted PostgreSQL OLTP database running in Docker for development. The same logical schema will be used for the AWS demonstration.
- **Initial data generator:** Python Faker, with project-owned generation logic to maintain realistic relationships and business constraints across customers, sellers, products, orders, order items, payments, and inventory.
- **Load method:** The generator inserts the historical seed records into PostgreSQL using repeatable scripts. It must support a configurable random seed, so test datasets can be reproduced.
- **Initial CDC capture:** Load the seed data before registering/starting the Debezium connector for the initial-snapshot demonstration. Debezium then snapshots the existing rows and continues streaming later committed changes. Connector startup and snapshot behaviour must be documented for restart scenarios.

#### Default baseline seed profile

The following is the proposed baseline dataset for the first end-to-end demonstration. It is a project test profile, not a claim about a real retailer's data volume. A smaller smoke-test profile and a larger configurable benchmark profile must also be supported.

| Source table | Baseline rows | Notes |
|---|---:|---|
| customers | 10,000 | Synthetic customer identities and profile attributes |
| sellers | 500 | Synthetic seller records |
| products | 2,000 | Products reference sellers |
| orders | 25,000 | Orders reference customers |
| order_items | 50,000+ | Order lines reference orders and products |
| payments | 30,000+ | Payment records reference orders; multiple payments may exist per order |
| inventory | 2,000 | Initial product/warehouse stock records |
| **Total** | **Approximately 119,500+** | Actual generated row counts must be recorded in the run output |

The generator must preserve referential integrity, use valid business states and timestamps, and create plausible relationships (for example, order items must reference existing products and orders). Counts may vary for dependent entities such as order items and payments; the run report is the source of truth for actual generated counts.

#### Ongoing transactional changes

After the initial snapshot, a separate Python transaction simulator will create realistic business activity by issuing committed SQL transactions against PostgreSQL. It should support configurable operation rates and a repeatable test mode. Initial scenarios include customer registration and profile updates, product or inventory changes, order creation, payment status changes, order cancellation, and controlled delete tests. Related changes (for example, creating an order and its order items) should be committed in a transaction where appropriate.

Hard deletes should be limited to designated test records or entities where deletion is valid. For normal business lifecycle events, prefer status changes or soft-delete attributes so referential integrity and historical analysis are retained. The project must still include controlled delete-event tests to verify CDC delete handling.

#### Optional external historical dataset

The Olist Brazilian E-Commerce dataset may be evaluated as an optional one-time historical seed source for additional realistic analytics scenarios. It is not required for the MVP and must not be mixed into the default Faker dataset without an explicit mapping and provenance decision. Olist is static historical data: it does not create ongoing CDC activity. If used, it must first be reviewed for licensing, privacy suitability, schema compatibility, and field-level anonymization; the resulting records must be loaded into PostgreSQL before Debezium captures them. Subsequent changes must still be generated through PostgreSQL transactions.

#### Data flow ownership

| Stage | Owner/component | Responsibility |
|---|---|---|
| Initial historical data | Python Faker seed generator | Generate deterministic, relationally consistent source records |
| Source of truth | PostgreSQL | Store operational entities and commit business transactions |
| Ongoing activity | Python transaction simulator | Execute inserts, updates, and controlled deletes against PostgreSQL |
| Change capture | Debezium PostgreSQL connector | Read committed changes from the WAL and publish CDC events |
| Event transport | Apache Kafka | Buffer and distribute keyed CDC events |
| Raw landing | Bronze writer | Persist the original CDC event and ingestion metadata |

### 9.2 Source entities

| Entity | Example primary key | Important attributes | Main use |
|---|---|---|---|
| customers | customer_id | name, email, city, created_at, updated_at | Customer history and segmentation |
| sellers | seller_id | seller_name, city, created_at, active | Seller and marketplace analytics |
| products | product_id | seller_id, sku, name, category, price, active | Product and seller analytics |
| orders | order_id | customer_id, order_status, order_total, created_at, updated_at | Sales and order lifecycle |
| order_items | order_item_id | order_id, product_id, quantity, unit_price | Product-level sales |
| payments | payment_id | order_id, payment_status, amount, payment_method, updated_at | Payment outcomes |
| inventory | inventory_id | product_id, warehouse_code, quantity_available, updated_at | Stock movement and availability |

The exact column definitions, constraints, indexes, and relationships will be specified in `DATABASE_DESIGN.md`. The MVP source domain includes sellers; products reference sellers where applicable.

### 9.3 Logical data layers

| Layer | Purpose | Data characteristics |
|---|---|---|
| Bronze | Preserve source changes | Append-only raw CDC events plus ingestion metadata |
| Silver | Provide clean, deduplicated entities | Typed, normalized Iceberg tables; current state and required history |
| Gold | Serve analytical use cases | Business metrics, fact/dimension models, and aggregates |

### 9.4 Proposed analytical outputs

- `fact_orders`: one row per order, with documented treatment of order updates.
- `fact_order_items`: one row per order item.
- `fact_payments`: one row per payment or payment event, depending on the chosen grain.
- `fact_inventory_movements`: inventory changes over time.
- `dim_customer`: customer dimension with SCD Type 2 history.
- `dim_product`: product dimension.
- `daily_sales`: daily revenue and order aggregates.
- `payment_performance`: payment success/failure metrics.

Every table must document its grain, primary/business key, update semantics, and late-arriving data treatment. Exact dimensional-model choices will be finalized in `DATABASE_DESIGN.md`.

### 9.5 Synthetic data and privacy

- The default MVP dataset must be generated with Python Faker and project-owned relational/business rules.
- All customer names, email addresses, seller identities, payment references, and other identifiers must be synthetic.
- No real payment-card numbers, authentication secrets, or real customer data may be used.
- Dataset generation must support deterministic seeds for repeatable tests and record the seed/profile used.
- The transaction simulator must generate valid business transitions and preserve relational integrity. Deliberately invalid records may be introduced only by isolated data-quality test fixtures.
- Any optional external dataset must undergo licensing, privacy, and schema review before use; it is not part of the default MVP.
- Any sample data committed to Git must be small, synthetic, and clearly labelled.

## 10. Non-functional requirements

| ID | Category | Requirement / target |
|---|---|---|
| NFR-001 | Reliability | A committed source change must not be silently lost during a tested component restart. Delivery may be at least once; duplicates must be detectable and safely handled. |
| NFR-002 | Idempotency | Re-running the same bounded input must not change the final business result after the first successful application. |
| NFR-003 | Data correctness | Required-key, duplicate-current-row, referential-integrity, and reconciliation checks must be automated for the supported entities. |
| NFR-004 | Freshness | Target p95 source-commit-to-queryable latency is under 15 minutes for the documented demonstration workload and configured processing schedule. This is a project target, not an enterprise SLA. |
| NFR-005 | Scale test | Provide a repeatable benchmark profile targeting at least 100,000 initial source records and 10,000 subsequent changes. Record actual results and environment details; do not claim unmeasured scale. |
| NFR-006 | Performance | Spark transformations should use columnar formats, avoid unnecessary full scans, and document partitioning and file-size choices. |
| NFR-007 | Recoverability | Document recovery steps for connector restarts, Kafka consumer restarts, failed writes, failed Spark jobs, and failed Iceberg commits. |
| NFR-008 | Observability | Each processing run must expose status, duration, records read/written, failures, and freshness information. |
| NFR-009 | Security | Use least-privilege IAM for AWS access; never commit access keys, credentials, or `.env` files. |
| NFR-010 | Privacy | Synthetic data only; logs must not expose credentials or sensitive connection strings. |
| NFR-011 | Portability | Core development and tests should run locally with Docker; AWS-specific deployment configuration must be isolated. |
| NFR-012 | Maintainability | Pin tested container and library versions; provide configuration examples and clear module boundaries. |
| NFR-013 | Cost | Cloud resources must be created on demand, use small development settings, and have a documented cleanup procedure. No continuously running paid cluster is required for the portfolio demonstration. |
| NFR-014 | Reproducibility | A clean checkout must be installable by following the README without undocumented manual steps. |

## 11. Delivery semantics and correctness rules

The platform must be explicit about its guarantees. It will not claim end-to-end exactly-once processing across independent systems.

- **Source capture:** Debezium reads committed PostgreSQL changes from logical replication. Connector offsets and replication-slot state must be persisted appropriately for the chosen local/cloud setup.
- **Kafka:** Events are keyed by the source entity's primary key where possible. Kafka ordering is guaranteed within a partition, not globally across topics or partitions.
- **Bronze writer:** Persist an event batch before committing the associated Kafka offsets. A crash after the object write but before offset commit can cause replay; this is expected and must be safe downstream.
- **Event identity:** Use `event_id = SHA256(topic + "|" + partition + "|" + offset)` as the transport identity for Kafka redelivery. Retain Debezium source LSN, transaction ID, table, operation, and primary key as audit and ordering diagnostics. Do not use ingestion timestamp alone as the identity. A connector reset that republishes source changes at new Kafka coordinates is a controlled rebuild/reconciliation case, not covered by `event_id` alone.
- **Deduplication:** Deduplicate replayed event deliveries while preserving legitimate repeated updates to the same entity.
- **State application:** Apply changes in source order for each entity key where ordering metadata is available. Snapshot/read events establish initial state; create/update events apply changes; delete events follow the documented delete policy.
- **Iceberg writes:** Use atomic table commits. Retried jobs must identify the input range or processing batch so a retry does not double-apply a change.
- **Reconciliation:** Compare the resulting current state with the PostgreSQL source for a bounded test case or deterministic aggregate.

## 12. Success metrics

These metrics assess whether the project meets its learning and portfolio objectives. They are not claims about production service-level guarantees.

| Metric | Target for the documented test profile | Evidence |
|---|---:|---|
| Initial snapshot | At least 100,000 synthetic source records loaded in the benchmark profile | Run log and benchmark report |
| Change coverage | Insert, update, and delete demonstrated for every supported entity | Integration test report |
| CDC-to-queryable freshness | p95 under 15 minutes for the configured demonstration workload | Timestamped event-to-table measurement |
| Duplicate correctness | Replayed test events do not create duplicate current-state records | Automated replay test |
| Recovery | Connector/writer/job restart test completes without silent loss of committed test changes | Failure-injection test and reconciliation output |
| Data quality | All mandatory primary-key and duplicate-current-row checks pass on the clean dataset | Quality report |
| Reproducibility | A fresh local setup can complete the documented happy path | Setup verification checklist |
| CI | Required lint and unit-test checks pass on the main branch | GitHub Actions run |
| Cloud query | Documented Athena queries execute against catalogued Iceberg tables | Query screenshots or saved results |

For every benchmark, record machine/container resources, data volume, configuration, duration, and known bottlenecks. If a target is not achieved, report the measured result honestly and explain the limiting factor.

## 13. Analytics acceptance scenarios

The project is accepted only when the following end-to-end scenarios pass.

### Scenario 1 — Initial snapshot

**Given** PostgreSQL contains a generated dataset, **when** the Debezium connector starts and completes its initial snapshot, **then** the relevant Kafka topics and Bronze storage contain the snapshot records, and the Silver current-state tables contain the expected entities after processing.

### Scenario 2 — Insert and update

**Given** an existing customer or order, **when** a new record is inserted or an existing record is updated, **then** the CDC event is captured, persisted, processed, and reflected in the appropriate Silver table. Replaying the same event must not create a second current-state row.

### Scenario 3 — Delete

**Given** an existing supported entity, **when** it is deleted in PostgreSQL, **then** the delete event reaches Bronze and the target applies the documented delete policy. The test must verify both current-state correctness and historical retention where applicable.

### Scenario 4 — Customer history

**Given** a customer attribute changes, **when** the SCD Type 2 transformation runs, **then** the previous dimension version is closed, the new version is current, and effective-time fields are populated consistently.

### Scenario 5 — Duplicate delivery

**Given** an event batch already stored in Bronze, **when** the same Kafka events are delivered again after a simulated offset/restart scenario, **then** the final Silver and Gold business results remain correct.

### Scenario 6 — Failure recovery

**Given** the Bronze writer or a processing task fails during a test, **when** the component is restarted and the workflow is retried, **then** the pipeline resumes from durable progress and reconciliation detects no missing committed test changes.

### Scenario 7 — Data quality failure

**Given** an invalid record with a missing required key or an invalid relationship, **when** quality checks run, **then** the record is quarantined or the relevant task fails according to policy, and the failure is visible in logs and the Airflow run.

### Scenario 8 — Analytical query

**Given** the Gold tables have been successfully built and catalogued, **when** an analyst runs the documented revenue and payment queries, **then** the results match the expected values from the synthetic test dataset.

## 14. Testing strategy

### 14.1 Unit tests

- CDC envelope parsing and normalization.
- Event identity and deduplication logic.
- Upsert and delete handling.
- SCD Type 2 logic.
- Data quality rules.
- Partition/path generation.
- Configuration validation.

### 14.2 Integration tests

- PostgreSQL → Debezium → Kafka event capture.
- Kafka → Bronze object storage writes.
- Bronze → PySpark → Iceberg processing.
- Airflow DAG dependency and retry behaviour.
- Catalog registration and Athena query validation in AWS integration runs.

### 14.3 Failure-injection tests

- Stop the Bronze writer after an object write but before offset commit.
- Restart Kafka Connect and verify connector progress.
- Re-run a previously processed input batch.
- Fail a Spark task and retry it.
- Introduce duplicate and out-of-order events where the source/test setup permits.
- Introduce an additive schema change and a deliberately unsupported breaking change.

### 14.4 Data validation tests

- Source-to-target counts for a bounded snapshot.
- Deterministic aggregates for orders and payments.
- Primary-key uniqueness.
- No more than one current SCD Type 2 row per customer.
- Foreign-key relationship checks.
- Delete-policy validation.

## 15. Security, privacy, and cost requirements

### Security

- Use IAM roles or short-lived credentials for AWS workloads wherever available.
- Use separate permissions for read, write, catalog, and query operations where practical.
- Keep local secrets in an ignored `.env` file or a local secret manager.
- Provide `.env.example` with placeholders only.
- Never include real credentials, customer data, or payment data in Git history.
- Do not expose PostgreSQL, Kafka, Airflow, or object-store administration ports publicly in the AWS deployment.

### Cost controls

- Run PostgreSQL, Kafka, Debezium, Airflow, and local Spark through Docker for the main development loop.
- Use local S3-compatible storage for rapid development when it does not compromise the test being performed.
- Use AWS S3, Glue Catalog, Glue jobs, and Athena only for focused integration demonstrations.
- Avoid permanently running EMR, MSK, NAT gateways, or other expensive infrastructure for this portfolio project.
- Tag created resources and include a Terraform destroy / cleanup guide.
- Record actual AWS charges after cloud experiments; do not publish estimated costs as actual spend.

## 16. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| CDC connector configuration or version mismatch | Pipeline cannot start or capture changes | Pin compatible versions, provide health checks, and document connector registration and troubleshooting. |
| Replication slot retains WAL when consumers are stopped | PostgreSQL storage growth | Monitor slot lag, provide a shutdown procedure, and remove abandoned slots only after confirming the connector is no longer required. |
| Duplicate delivery across storage boundaries | Incorrect analytical results | Use at-least-once semantics, deterministic event identity, deduplication, and idempotent table writes. |
| Out-of-order updates | Older values overwrite newer values | Preserve source-position metadata and apply per-key ordering rules. |
| Small files reduce query performance | More expensive or slow analytical queries | Buffer Bronze writes and compact Iceberg data files as part of maintenance. |
| Local emulation differs from AWS managed services | Cloud-only issues appear late | Maintain a small, repeatable AWS integration test for Glue Catalog, Glue execution, and Athena. |
| AWS costs exceed the project budget | Unwanted spend | Use on-demand resources, budgets/alerts where available, small workloads, and cleanup automation. |
| Project scope becomes too large | Incomplete portfolio deliverable | Protect MVP scope; treat Databricks, Flink, dashboards, and advanced governance as future extensions. |
| Synthetic benchmark is mistaken for production proof | Misleading resume claims | Publish workload configuration and measured results, and state the limits of the test environment. |

## 17. Milestones and delivery sequence

Milestones are ordered by dependency. Dates are intentionally omitted; completion should be based on exit criteria rather than optimistic calendar estimates.

| Milestone | Deliverables | Exit criteria |
|---|---|---|
| M0 — Project foundation | Repository structure, README skeleton, Docker Compose, PostgreSQL schema, synthetic data generator | Local source database starts and repeatable seed data is available. |
| M1 — CDC ingestion | Debezium connector, Kafka topics, snapshot and change-event tests | Insert/update/delete changes are visible in Kafka with source metadata. |
| M2 — Bronze layer | Durable object-storage writer, ingestion metadata, replay handling | Raw events are persisted and writer restart/replay tests pass. |
| M3 — Lakehouse processing | PySpark jobs, Iceberg tables, Silver current state, initial Gold outputs | Snapshot and incremental changes produce correct queryable tables. |
| M4 — Data reliability | Deduplication, SCD Type 2, quality checks, reconciliation, failure tests | Required acceptance scenarios pass and limitations are documented. |
| M5 — Orchestration and operations | Airflow DAGs, logs, metrics, runbook | Workflow can be triggered, monitored, retried, and debugged. |
| M6 — AWS demonstration | S3, Glue Catalog, Glue processing, Athena, selected Terraform resources | Cloud integration queries pass and resources can be cleaned up. |
| M7 — Portfolio release | CI, architecture diagrams, benchmark report, screenshots, demo recording | A reviewer can reproduce the happy path and understand design decisions from the repository. |

## 18. Definition of done

The project is ready to be presented to hiring teams when:

- [ ] A clean checkout can start the local environment using documented commands.
- [ ] PostgreSQL contains the documented synthetic source entities.
- [ ] Debezium completes an initial snapshot and captures inserts, updates, and deletes.
- [ ] Kafka events are persisted to the Bronze object store with source and ingestion metadata.
- [ ] Bronze events can be replayed without corrupting the target state.
- [ ] PySpark builds the required Iceberg Silver and Gold tables.
- [ ] SCD Type 2 customer history is implemented and tested.
- [ ] Airflow orchestrates processing and quality validation.
- [ ] Failure and recovery scenarios are demonstrated and documented.
- [ ] Required SQL analytics queries return expected results.
- [ ] The AWS integration path exposes tables through Glue Catalog and Athena.
- [ ] Unit and integration tests run from documented commands; CI checks pass.
- [ ] Architecture, data model, operating, failure-recovery, and setup documentation are complete.
- [ ] Benchmark results and cloud costs are reported honestly.
- [ ] No secrets or real personal/payment data are committed.

## 19. Repository deliverables

The implementation should produce the following documentation and code artefacts:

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

The exact directory names may evolve during implementation, but the separation of source ingestion, processing, orchestration, infrastructure, tests, and documentation should remain clear. Python packaging uses **uv** (`pyproject.toml` + `uv.lock`).

## 20. Architecture decisions (resolved)

The following items were open in earlier PRD drafts and are **resolved in `ARCHITECTURE.md` §19**. Do not re-litigate them during implementation:

| Decision | MVP choice |
|---|---|
| Local object storage | MinIO (AWS S3 in cloud demo) |
| Bronze writer | Custom Python Kafka consumer |
| Local Iceberg catalog | HadoopCatalog; AWS uses Glue Data Catalog |
| Spark execution | Local Spark for development; AWS Glue for cloud demo; portable PySpark |
| Silver delete policy | Retain `is_deleted` tombstones in current-state tables |
| Customer SCD Type 2 attributes | `name`, `email`, and `city` |
| Processing trigger | Configurable five-minute Airflow schedule by default, plus manual trigger |
| Event identity | `SHA256(topic\|partition\|offset)`; source LSN/txId retained for audit/order |

## 21. Glossary

| Term | Definition |
|---|---|
| CDC | Change Data Capture; capturing inserts, updates, and deletes from a source system. |
| WAL | PostgreSQL Write-Ahead Log, from which logical replication can stream committed changes. |
| Debezium | A CDC platform that reads database changes and publishes change events to Kafka. |
| Bronze / Silver / Gold | Logical data lake layers for raw, cleaned, and business-ready data. |
| Iceberg | An open table format for large analytical datasets, supporting features such as schema evolution and atomic table commits. |
| SCD Type 2 | A dimensional modelling technique that preserves historical versions of changing attributes. |
| Idempotency | The property that repeating an operation does not produce an incorrect additional effect. |
| At-least-once delivery | A delivery model where events are not silently dropped under the defined recovery assumptions, but may be delivered more than once. |
| Data freshness | The delay between a source change and its availability in the target analytical layer. |
| Reconciliation | Comparing source and target data or aggregates to detect missing or incorrect results. |

---

## Appendix A — Portfolio presentation guidance

When presenting this project in a resume, GitHub README, or interview:

- Describe only components that have actually been implemented and tested.
- Report measured record counts, event throughput, latency, recovery time, and cloud cost with the test environment clearly stated.
- Include one architecture diagram and one data-flow diagram.
- Show a source update being captured, persisted, transformed, and queried end to end.
- Demonstrate at least one failure/replay test; this is stronger evidence than a diagram alone.
- Explain why the project uses at-least-once delivery with deduplication instead of claiming exactly-once delivery across the entire stack.
- Be prepared to explain Kafka partitioning, PostgreSQL replication slots, Spark shuffles, Iceberg commits, SCD Type 2, Airflow retries, and data reconciliation.

**Resume positioning:** Real-Time E-commerce CDC Lakehouse | Python, SQL, PostgreSQL, Debezium, Kafka, PySpark, AWS S3, AWS Glue, Apache Iceberg, Athena, Airflow.

Use this technology line only after the listed tools are genuinely part of the working implementation.
