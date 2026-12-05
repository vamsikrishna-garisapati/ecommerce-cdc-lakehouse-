# Failure Recovery Runbook — Real-Time E-commerce CDC Lakehouse

**Document version:** 1.0  
**Status:** Design specification / implementation runbook  
**Applies to:** Local Docker development and the hybrid AWS demonstration environment  
**Related documents:** `PRD.md`, `ARCHITECTURE.md`, `DATABASE_DESIGN.md`, `INGESTION_PIPELINE.md`, `PROCESSING_PIPELINE.md`, `DEPLOYMENT.md`, `TESTING_STRATEGY.md`

---

## 1. Purpose

This document defines how to detect, contain, investigate, recover from, and verify failures across the Real-Time E-commerce CDC Lakehouse.

The runbook is intended to make failure handling part of the system design rather than an informal collection of restart commands. It identifies durable recovery boundaries, state that must be preserved, safe replay methods, and actions that require operator review.

The primary recovery goals are:

1. Avoid silent loss of committed source changes.
2. Preserve raw source evidence in immutable Bronze data once landed.
3. Make retries safe through deterministic batch identity, event deduplication, and idempotent Iceberg writes.
4. Prevent partially completed processing runs from being reported as successful.
5. Restore service without casually deleting PostgreSQL, Kafka, Debezium, S3, Iceberg, or control-state data.
6. Produce evidence that the recovered output is correct, not merely that containers are running.

This is a project engineering runbook. It does **not** claim production-grade high availability, cross-region disaster recovery, fixed RPO/RTO, or exactly-once delivery.

## 2. Scope

### 2.1 In scope

- PostgreSQL source database and logical replication state.
- Debezium PostgreSQL connector and Kafka Connect internal state.
- Apache Kafka brokers, topics, partitions, offsets, and retention.
- Python Bronze writer and object/manifest durability protocol.
- MinIO local object storage and Amazon S3 demonstration storage.
- Bronze manifests and downstream processing control state.
- PySpark processing and Apache Iceberg Silver/Gold tables.
- Airflow orchestration and task retries.
- AWS Glue, Glue Data Catalog, and Athena integration.
- Local Docker volumes, Terraform-managed resources, logs, and evidence.

### 2.2 Out of scope

- Multi-region failover automation.
- Production database high availability and point-in-time recovery guarantees.
- A managed Kafka or managed Airflow migration.
- Automated cross-account disaster recovery.
- Guaranteed recovery from data that has expired from every configured retention layer.
- Recovery of real customer or payment data. The project uses synthetic data by design.

## 3. System recovery model

### 3.1 End-to-end data path

```mermaid
flowchart TD
    A[Python Faker / Transaction Simulator] --> B[PostgreSQL OLTP]
    B --> C[PostgreSQL WAL / Logical Replication Slot]
    C --> D[Debezium PostgreSQL Connector]
    D --> E[Kafka CDC Topics]
    E --> F[Python Bronze Writer]
    F --> G[Immutable Bronze Objects]
    F --> H[Bronze Manifests]
    G --> I[PySpark Processing]
    H --> I
    I --> J[Iceberg Silver Tables]
    J --> K[Iceberg Gold Tables]
    I --> L[Processing Control State]
    K --> M[Athena / Analytics]
```

### 3.2 Durable recovery boundaries

| Boundary | Durable state | What it can recover |
|---|---|---|
| Source | PostgreSQL data, WAL required by the active logical replication slot | Source rows and changes not yet safely captured, subject to WAL/slot health and storage availability |
| CDC transport | Kafka topic records and consumer offsets | Events already published to Kafka and still inside retention |
| Raw landing | Bronze objects plus valid manifests | Reprocessing without depending on Kafka, while the Bronze history is retained |
| Curated storage | Iceberg data files, metadata, snapshots and catalog metadata | Table state and repeatable processing from Bronze, subject to metadata/data retention |
| Orchestration | Airflow metadata and project processing control records | Run/task state and frozen input lists; these are not substitutes for data recovery |

No single component provides end-to-end atomicity. The pipeline deliberately prefers possible duplicate delivery over silent data loss:

- Bronze data object is written before its manifest.
- The manifest is written before Kafka offsets are committed.
- A processing run is marked successful only after all required Silver/Gold commits and quality checks have been verified.
- Reprocessing may repeat raw records or job attempts; downstream logic must make repeated application safe.

### 3.3 Recovery precedence

When deciding where to recover from, use the most durable valid evidence available:

1. **Bronze manifests and objects** for transformations and analytics rebuilds.
2. **Kafka retained records** when the event has not yet reached Bronze or when transport replay is required.
3. **PostgreSQL plus valid logical replication state** when the connector can resume safely.
4. **A controlled source re-snapshot and target rebuild** when the previous connector position cannot be trusted.

Do not start with offset resets, replication-slot deletion, topic deletion, bucket deletion, or direct Iceberg metadata manipulation.

## 4. Delivery semantics and correctness invariants

### 4.1 Delivery guarantee

The project uses **at-least-once delivery with idempotent downstream processing**. It does not promise exactly-once delivery across PostgreSQL, Debezium, Kafka, object storage, Spark, Iceberg, Airflow, and AWS Glue.

### 4.2 Invariants that recovery must preserve

| ID | Invariant | Verification |
|---|---|---|
| INV-001 | PostgreSQL remains the source of truth for operational entities | Compare source rows and reconciled current-state Silver rows for a frozen point in time |
| INV-002 | Debezium publishes committed database changes; the simulator never writes directly to Kafka | Inspect simulator implementation and connector/topic evidence |
| INV-003 | Bronze data objects are immutable after publication | Compare object key, checksum, and manifest; conflicting content must fail visibly |
| INV-004 | A manifest is the readiness signal; an object without a valid manifest is not processable | Manifest discovery validation |
| INV-005 | Kafka offsets do not advance past records whose object and manifest are not durable | Compare writer logs, manifest offset ranges, and committed group offsets |
| INV-006 | `event_id` identifies a Kafka record using topic, partition, and offset | Recompute identity during Bronze validation |
| INV-007 | `event_id` detects redelivery of the same Kafka record, not all semantic duplicates after a connector reset | Connector-reset test and documented reconciliation procedure |
| INV-008 | One active processing writer owns the shared Silver/Gold table set in the MVP | Inspect Airflow run/lease state and active Spark jobs |
| INV-009 | Processing retries use the same frozen input manifest list and contract version | Inspect `processing_inputs/<run_id>.json` |
| INV-010 | A batch has no success marker until every required stage and quality gate passes | Inspect control records and table commits |
| INV-011 | Replaying a customer change does not create duplicate SCD Type 2 versions | Check deterministic `customer_version_key`, one-current-row rule, and interval constraints |
| INV-012 | Replaying an inventory movement does not add a second logical movement | Check `event_id`-keyed Iceberg merge results |
| INV-013 | A failure in one Iceberg table does not imply all other tables rolled back | Inspect snapshots per table and resume from verified state |
| INV-014 | Bronze raw events are not deleted as a routine processing recovery action | Object retention and cleanup review |

### 4.3 Identity limitation after connector reset

The Bronze `event_id` is derived from Kafka coordinates:

```text
SHA256(topic + "|" + partition + "|" + offset)
```

It is stable when the same Kafka record is redelivered at the same topic, partition, and offset. If a connector is reset or a new snapshot republishes a source change at new Kafka coordinates, that record can have a different `event_id`.

Therefore:

- Do not treat `event_id` alone as a universal business-change identity.
- Retain Debezium source metadata, including source table, primary key, LSN, transaction metadata, operation, and source timestamp where available.
- A connector reset that republishes data requires controlled reconciliation or a clean target rebuild from a clearly bounded snapshot/history.
- Do not silently merge a new snapshot into existing historical SCD2 tables and assume there are no duplicates.

## 5. Severity and incident handling

### 5.1 Severity levels

| Severity | Definition | Example | Response posture |
|---|---|---|---|
| SEV-1 — Data integrity risk | Possible data loss, corruption, invalid ordering, or false success marker | Kafka offset advanced without manifest; conflicting immutable Bronze object; duplicated customer history | Pause affected pipeline stage immediately; preserve evidence; do not resume until integrity is understood |
| SEV-2 — Pipeline outage | A critical component is unavailable and backlog is growing | PostgreSQL, Kafka, Connect, or object storage unavailable | Restore dependency; monitor backlog/retention; resume from durable state |
| SEV-3 — Processing degradation | Processing is delayed or a non-critical task repeatedly fails | Airflow task retries, Glue Catalog transient issue, slow Spark job | Retry after checking idempotency and dependency health |
| SEV-4 — Observability or documentation issue | Run completes but an alert, metric, or evidence artifact is missing | Dashboard unavailable while logs and data are intact | Fix telemetry; verify data separately |

### 5.2 Standard incident workflow

1. **Detect:** Record the failing service, first observed time, environment, and alert/log reference.
2. **Contain:** Pause only the affected producer, consumer, connector, or processing run when continuing could worsen data integrity.
3. **Preserve evidence:** Capture Docker/container state, connector status, Kafka offsets, replication-slot state, object keys/manifests, Iceberg snapshots, and Airflow run IDs.
4. **Classify the boundary:** Determine whether the change is still only in PostgreSQL/WAL, published to Kafka, durable in Bronze, or committed to Iceberg.
5. **Check retention:** Verify WAL/slot, Kafka, and Bronze retention before choosing a recovery path.
6. **Recover:** Use the component-specific procedure in this document. Prefer restart/resume over reset/recreate.
7. **Reconcile:** Compare source, Bronze, Silver, and Gold counts/aggregates for a known test window or fixture set.
8. **Close:** Record root cause, recovery action, evidence, data-gap status, and any required prevention change.

### 5.3 Incident record template

```text
Incident ID:
Severity:
Environment: local | aws
Detected at (UTC):
Detected by:
Affected component(s):
Last known healthy time:
Source tables / Kafka topics affected:
Replication slot / connector name:
Kafka topic-partition-offset range:
Bronze manifest IDs / object keys:
Processing run ID / Airflow DAG run:
Iceberg table snapshots before / after:
Suspected failure boundary:
Retention status (WAL / Kafka / Bronze):
Containment action:
Recovery procedure used:
Reconciliation checks and results:
Data gap? yes | no | unknown
Root cause:
Follow-up actions:
Evidence links / log references:
```

## 6. Pre-recovery safety checklist

Before restarting, resetting, replaying, or deleting anything, answer these questions:

- [ ] Is the environment definitely the intended local or AWS development environment?
- [ ] Have the relevant logs and run IDs been captured?
- [ ] Is PostgreSQL source data intact?
- [ ] Does the logical replication slot still exist and remain valid?
- [ ] Are Debezium connector offsets and Kafka Connect internal topics intact?
- [ ] Are the Kafka records needed for recovery still inside topic retention?
- [ ] Are all expected Bronze manifests and referenced objects present?
- [ ] Do object size and checksum match each manifest?
- [ ] Is the exact input manifest list for the failed processing run available?
- [ ] Which Iceberg tables already committed snapshots for this run?
- [ ] Is there any active Spark/Glue job or competing Airflow run?
- [ ] Will the proposed action discard state or trigger a new snapshot?
- [ ] Is a backup/export required before proceeding?

If the source position, offset state, or table commit state cannot be determined, stop and classify the incident as a data-integrity risk rather than guessing.

## 7. Component recovery runbooks

## 7.1 PostgreSQL source database unavailable

**Symptoms**

- PostgreSQL health check fails or source connections time out.
- Transaction simulator cannot commit.
- Debezium connector reports connection errors or task failure.
- Replication-slot WAL retention may continue to grow while the database is reachable but the connector is not consuming.

**Likely causes**

- Container or host stopped.
- Invalid local configuration or credentials.
- Disk exhaustion or damaged local volume.
- Database startup/recovery failure.
- Network or DNS issue between Connect and PostgreSQL.

**Recovery procedure**

1. Pause the Python transaction simulator so it does not continuously generate failed requests.
2. Preserve PostgreSQL and Debezium logs before removing/recreating containers.
3. Check container status and volume mounts. Do not remove the PostgreSQL named volume.
4. Restore the PostgreSQL container/service and wait for readiness.
5. Verify the expected database, schema migrations, source tables, and row counts.
6. Verify that the logical replication slot and publication still exist.
7. Verify source writes with a controlled test transaction only after the database is healthy.
8. Resume the Debezium connector and inspect its state and replication-slot lag.
9. Resume the transaction simulator after CDC publishing is healthy.
10. Verify a new known source change appears once logically in Bronze and then in Silver.

**Validation**

- PostgreSQL readiness succeeds.
- No source tables or rows disappeared unexpectedly.
- Debezium resumes without an unplanned new snapshot.
- Replication-slot lag decreases after streaming resumes.
- A known insert/update/delete reaches Kafka and Bronze.

**Escalate / stop if** the database volume is missing, the source data is corrupt, the logical slot is invalidated, or the connector must be reset. Use the controlled re-snapshot procedure in Section 8.

## 7.2 Debezium / Kafka Connect unavailable

**Symptoms**

- Connector or task state is `FAILED`, `UNASSIGNED`, or not running.
- No new records appear in CDC topics despite committed source transactions.
- PostgreSQL replication-slot lag grows.

**Likely causes**

- Kafka Connect process stopped.
- Connector configuration or credentials invalid.
- Kafka unavailable.
- Connector plugin missing or incompatible.
- Invalid or removed replication slot/publication.
- Connect internal topics/offset state lost or reset.

**Recovery procedure**

1. Pause the transaction simulator if backlog growth or source load needs to be controlled.
2. Capture connector status, task trace, connector configuration with secrets redacted, and replication-slot details.
3. Confirm Kafka broker and Connect internal topics are healthy.
4. Confirm the PostgreSQL publication and replication slot still exist and are valid.
5. Correct the dependency or configuration problem without deleting connector state.
6. Restart/redeploy the existing connector using its persisted offsets and slot.
7. Confirm the connector is streaming rather than unexpectedly taking a new snapshot.
8. Monitor WAL retained by the slot and verify it is decreasing or stable.
9. Produce a known committed source change and verify the expected Kafka topic record.
10. Resume the simulator and monitor connector lag.

**Do not** delete the replication slot, delete Connect offset topics, or recreate the connector under a new identity as a first troubleshooting step.

## 7.3 Replication slot missing, invalidated, or unusable

**Why this is critical**

The connector may no longer be able to continue from the previous PostgreSQL change position. A new snapshot or connector reset can republish existing rows with new Kafka coordinates. This can produce new `event_id` values and may duplicate logical changes downstream.

**Recovery procedure**

1. Stop the transaction simulator and pause the affected connector.
2. Capture connector offsets, slot metadata, source row counts, current source timestamps/LSN information where available, and latest Bronze manifests.
3. Determine whether all records up to the previous connector position are safely present in Bronze.
4. Determine the missing source interval. If it cannot be established, treat the data as potentially gapped.
5. Select one approved strategy:
   - **Controlled re-snapshot and target rebuild:** create a consistent new ingestion generation, take a fresh snapshot, land its events in a distinguishable Bronze generation/prefix, build new Silver/Gold tables, reconcile, then switch consumers/catalog references.
   - **Explicit source reconciliation:** compare source current-state rows with Silver state, repair current-state tables, and separately document that historical event/SCD2 completeness may not be reconstructable.
6. Do not append a new snapshot directly into existing SCD Type 2 history without a documented deduplication/rebuild strategy.
7. Verify table counts, keys, aggregates, current-row constraints, and inventory history limitations.
8. Record whether full event history was preserved or whether only current-state reconciliation was achieved.

**Important limitation:** A current PostgreSQL table snapshot cannot recreate every historical update that occurred before the new snapshot. If those earlier changes were not retained in Kafka or Bronze, the missing history cannot be fabricated.

## 7.4 Kafka broker or topic unavailable

**Symptoms**

- Producer/consumer connection errors.
- Debezium cannot publish.
- Bronze writer cannot consume.
- Kafka consumer lag grows or topic partitions are unavailable.

**Recovery procedure**

1. Pause the simulator if required to control source write volume.
2. Capture broker logs, topic descriptions, partition leaders, consumer group offsets, and Connect status.
3. Restore the broker using the existing Kafka data volume and configuration.
4. Verify all required CDC topics and Connect internal topics exist.
5. Verify partitions have leaders and the Bronze writer group can reconnect.
6. Resume Debezium and observe records being published.
7. Restart the Bronze writer only after Kafka is healthy.
8. Verify the last committed offset per partition and the next durable Bronze manifest.
9. Compare connector and consumer lag to confirm backlog is draining.

**Do not** delete Kafka data volumes or internal topics to make the broker start unless the environment is intentionally being reset and a full replay/re-seed plan is approved.

## 7.5 Kafka retention exceeded before Bronze capture

**Symptoms**

- The Bronze writer was unavailable longer than topic retention.
- Required topic records are no longer available at the expected offsets.
- Consumer group offset points before the earliest retained record.

**Recovery procedure**

1. Pause downstream publication/processing for the affected source tables.
2. Record earliest/latest offsets, retention configuration, group offsets, connector position, and affected time range.
3. Determine whether the corresponding source changes exist in PostgreSQL and whether the connector can still resume.
4. If the connector can resume from a valid source slot, restore transport and Bronze capture, then verify the missing interval is republished.
5. If the slot cannot resume, use the controlled re-snapshot/reconciliation procedure.
6. Mark any unprovable historical interval as a data gap.
7. Rebuild or reconcile affected targets and rerun quality checks.

Never state that recovery is complete solely because the consumer group has returned to zero lag. Validate the missing offset interval and output data.

## 7.6 Bronze writer failure

**Symptoms**

- Kafka consumer lag grows.
- No new manifests appear.
- Writer reports serialization, upload, checksum, permission, or commit failures.

**Recovery procedure**

1. Stop or leave the failed writer stopped; do not manually advance Kafka offsets.
2. Capture topic/partition, current committed offsets, in-flight batch details, object keys, manifests, and writer logs.
3. Determine the last fully durable batch per topic-partition.
4. Check object storage and inspect any object written without a manifest.
5. If an object and manifest both exist and match the expected batch, verify the committed Kafka offset. If the offset was not committed, redelivery is expected.
6. If an object exists without a manifest, treat it as an orphan—not as processable data. Let the writer retry safely or use a documented repair routine that verifies content before creating the manifest.
7. If a manifest exists but checksum/size does not match, quarantine the batch and investigate; do not modify the object in place.
8. Fix the root cause and restart the writer with automatic offset commits disabled.
9. Confirm it resumes from committed offsets and creates valid manifests.
10. Verify Silver deduplication prevents duplicate logical effects from replayed records.

**Key rule:** Kafka offsets are committed only after the payload object and its manifest are durable. Never manually commit beyond an unpersisted record.

## 7.7 MinIO or S3 unavailable

**Symptoms**

- Bronze writer upload errors.
- Manifest listing or checksum validation fails.
- Spark cannot read Bronze objects or write Iceberg data files.

**Local MinIO recovery**

1. Confirm the MinIO container is running and the named volume is mounted.
2. Check available disk space and MinIO logs.
3. Restart the service without deleting its data volume.
4. Verify the expected bucket and object paths exist.
5. Perform a controlled read/write/checksum test using the application identity.
6. Resume the Bronze writer or processing job only after storage is healthy.

**AWS S3 recovery**

1. Record AWS region, bucket, prefix, request ID, error code, and affected job/run ID.
2. Check IAM permissions, bucket policy, encryption configuration, endpoint/region, and service availability.
3. Verify whether the failed operation created a partial object, a complete object, or no object.
4. Do not assume an upload failed merely because the client timed out; inspect the exact key and checksum.
5. Retry using immutable keys and manifest validation.
6. Confirm the writer does not commit offsets until both object and manifest writes are confirmed.

Do not make the bucket public or broaden IAM permissions to `*` as a troubleshooting shortcut.

## 7.8 Bronze manifest missing, corrupt, or inconsistent

**Symptoms**

- A data object exists but no manifest is present.
- Manifest JSON is invalid or has unsupported version.
- Data object size or checksum differs from manifest.
- Manifest topic/table/partition/offset information conflicts with the object path or records.

**Recovery procedure**

1. Exclude the batch from downstream processing. The manifest is the readiness signal.
2. Preserve the original object and invalid manifest for investigation.
3. Check writer logs and Kafka offsets to determine whether the batch was committed.
4. If the Kafka records remain available, allow a safe writer retry using the expected immutable-batch rules.
5. If records are no longer available but the object contents are complete and trustworthy, use a separately reviewed repair utility to validate every record and checksum before emitting a corrected manifest. Record the repair actor, timestamp, original key, and reason.
6. If completeness cannot be proven, do not manufacture a manifest. Recover from Kafka/source or classify the interval as a data gap.
7. Rerun manifest discovery and validation.

## 7.9 Spark processing job failure before Iceberg commit

**Symptoms**

- Spark application fails during read, normalization, shuffle, transformation, or write preparation.
- No Iceberg snapshot was committed for the failed target table.
- Airflow task is failed/retrying.

**Recovery procedure**

1. Capture Spark application ID, Airflow run/task ID, processing contract version, frozen manifest list, and exception stack.
2. Confirm no target Iceberg snapshot was committed by the failed write.
3. Fix the cause (bad input, resource pressure, schema mismatch, code defect, or permissions).
4. Retry with the same frozen manifest list and processing version, unless the code fix intentionally increments the processing contract version.
5. Verify output counts, target keys, and quality rules.
6. Mark the batch successful only after all downstream stages pass.

If a Spark write may have committed despite a client-side exception, inspect Iceberg snapshots and target data before retrying. Do not infer commit state from the driver exception alone.

## 7.10 Partial multi-table Iceberg commit

**Why this happens**

Silver and Gold consist of multiple Iceberg tables. The project does not have one transaction spanning all tables. A run can commit one table and fail before another table is updated.

**Recovery procedure**

1. Pause competing processing runs for the shared table set.
2. Capture the exact input manifests, processing contract version, and run ID.
3. Inspect snapshot history and commit metadata for every affected Silver and Gold table.
4. Compare committed tables with the intended run input and transformation version.
5. Resume from the last **verified** stage. Re-check whether earlier writes already applied the batch.
6. Re-run deterministic `MERGE` operations for tables that are incomplete or whose commit state is uncertain.
7. Recompute affected Gold aggregates from authoritative Gold facts if aggregate state is unclear.
8. Run cross-table and source-to-target reconciliation.
9. Write the success marker only when all required tables and quality gates are complete.

Do not manually delete Iceberg data files, metadata JSON, manifest lists, or snapshots to force a rollback. Use supported Iceberg operations and rebuild into a new namespace when the existing state cannot be safely repaired.

## 7.11 Customer SCD Type 2 inconsistency

**Symptoms**

- More than one current row exists for a customer.
- Validity intervals overlap.
- A replay creates duplicate version rows.
- Previous version was closed but the replacement version was not inserted.

**Recovery procedure**

1. Pause processing for customer history and downstream Gold dimensions.
2. Capture the customer's source events, event IDs, source metadata, current Iceberg snapshots, and processing run IDs.
3. Identify the last valid ordered customer event sequence from Bronze manifests.
4. Derive the expected history deterministically from the retained events, respecting the documented initial-snapshot limitation.
5. Compare current table rows with the expected versions using the deterministic `customer_version_key`.
6. Apply a controlled repair/rebuild using an idempotent Spark job. Prefer rebuilding the affected customer keys into a staging table/namespace and validating before replacing the affected output.
7. Validate exactly one current version per customer and no invalid/overlapping intervals.
8. Rebuild or refresh `dim_customer` and dependent Gold facts as required.
9. Resume normal processing and add a regression test for the failure.

Do not update validity timestamps by guessing. If source event order or time is ambiguous, quarantine the customer history and document the unresolved condition.

## 7.12 Inventory movement duplication or missing before-image

**Symptoms**

- Duplicate `fact_inventory_movements` rows.
- Unexpected quantity deltas.
- An update event has no usable `before` image.
- `inventory_current` is correct but movement history is incomplete.

**Recovery procedure**

1. Pause inventory movement publication to Gold.
2. Capture the source event, `event_id`, primary key, before/after payload, replica identity configuration, and table snapshots.
3. Verify that `public.inventory` uses the documented `REPLICA IDENTITY FULL` setting and that `dbz_ecommerce_publication` has `publish_generated_columns = stored` (required so STORED `quantity_available` is publishable under FULL replica identity).
4. Recompute expected movement identity and delta from the original event.
5. Repair using event-ID-keyed idempotent `MERGE` or rebuild the affected inventory movement range from retained Bronze events.
6. Reconcile current inventory state separately from historical movement completeness.
7. If a before-image was not captured and cannot be recovered, quarantine the movement. Do not substitute zero or invent a delta.
8. Re-run inventory quality checks and downstream aggregates.

## 7.12a Trigger / monitor / retry (M5 quick reference)

Full operator steps live in [`orchestration/OPS_RUNBOOK.md`](orchestration/OPS_RUNBOOK.md).

```bash
make airflow-up
make airflow-list
make airflow-trigger DAG_ID=ecommerce_lakehouse
make pipeline-health
```

- Monitor: Airflow UI `http://127.0.0.1:8080`, task logs, `monitoring/metrics/last_run.json`.
- Retry: clear failed task in UI (idempotent Spark MERGE); do not run concurrent writers (`max_active_runs=1`).
- Debug: `make airflow-logs`; host Spark still via `make process-bronze` when Airflow runs in Docker.

## 7.13 Airflow scheduler, worker, or metadata database failure

**Symptoms**

- DAGs are not scheduled or tasks remain queued.
- Task state appears stale after a worker restart.
- Airflow UI/scheduler cannot connect to its metadata database.

**Recovery procedure**

1. Capture DAG run IDs and task states before restarting services.
2. Confirm PostgreSQL metadata database health separately from the CDC source database.
3. Restore the metadata database volume and Airflow services without deleting metadata state.
4. Check whether Spark/Glue jobs launched by a task are still running independently.
5. Inspect Iceberg commits and processing control state before clearing/re-running tasks.
6. Re-run only after checking the exact frozen manifest input list and table commit state.
7. Confirm no two active runs mutate the same shared Iceberg table set.
8. Verify the DAG does not mark a batch successful when any required dependency or quality task failed.

Airflow task state is orchestration metadata, not the authoritative record of whether an Iceberg commit happened.

## 7.14 AWS Glue job or Glue Data Catalog failure

**Symptoms**

- Glue job fails or times out.
- Catalog database/table operations fail.
- Athena cannot discover Iceberg tables.

**Recovery procedure**

1. Record AWS region, Glue job name/run ID, CloudWatch log stream, error code, input manifests, and processing contract version.
2. Confirm S3 object access, KMS permissions if configured, job role permissions, Glue version, and Spark/Iceberg runtime compatibility.
3. Inspect Iceberg table snapshots to determine whether the job committed before failing.
4. If no commit occurred, fix the dependency and retry the same frozen input set.
5. If one or more commits occurred, use the partial-commit procedure before rerunning.
6. For catalog failures, verify the catalog database, table metadata location, and permissions; do not manually edit table metadata files.
7. Validate table visibility through Glue Data Catalog and run bounded Athena queries.
8. Record Glue job run ID and Athena query IDs as recovery evidence.

## 7.15 Athena query failure

**Symptoms**

- Table not found or metadata cannot be loaded.
- Query fails due to unsupported type/format or workgroup configuration.
- Query scans more data than expected or times out.

**Recovery procedure**

1. Capture Athena query execution ID and complete error details.
2. Confirm the Glue Data Catalog database/table is correct.
3. Confirm Iceberg table location and metadata are valid.
4. Confirm the Athena engine/workgroup supports the selected table format and configured features.
5. Check the query-results S3 location separately from Bronze/Iceberg data prefixes.
6. Retry a small bounded query, then the analytical query.
7. Review bytes scanned and query plan before repeating expensive queries.

Athena query failure does not, by itself, indicate that the underlying Iceberg data has been lost.

## 8. Controlled replay and rebuild procedures

### 8.1 Replay decision matrix

| Recovery source | Use when | Preconditions | Main caution |
|---|---|---|---|
| Kafka transport replay | Required records are still retained and the connector/topic history is trusted | Topic/partition/offset interval is known; consumer group behavior is understood | Can create new raw batches; downstream must deduplicate |
| Bronze replay | Transformation logic failed or curated tables need rebuilding | Manifests and object checksums validate; exact inputs are selected | Replay must use a recorded processing contract version |
| Targeted table rebuild | One or more curated tables are inconsistent | Source Bronze history is sufficient for that table's derivation | Dependent Gold tables may need rebuild too |
| Full target rebuild | Multiple Silver/Gold tables are inconsistent or connector history was reset | A complete, bounded Bronze generation is available | Build in a new namespace and validate before switching |
| Source re-snapshot | Connector offset/slot cannot be recovered or a deliberate full refresh is needed | Snapshot and Bronze generation are coordinated | Snapshot cannot recreate missing historical updates |
| Current-state reconciliation | Event history is unavailable but current source state is trusted | Source state is available and the limitation is documented | Does not restore missing SCD2 or movement history |

### 8.2 Bronze replay procedure

1. Identify the exact failed/target batch IDs and processing contract version.
2. Validate every manifest and referenced object (existence, size, checksum, supported schema, topic/table allowlist).
3. Freeze the input manifest URI/checksum list in processing control state.
4. Confirm no active run owns the target Silver/Gold tables.
5. Re-run normalization, deduplication, Silver merges, Gold builds, and quality gates using the same input set.
6. Inspect Iceberg snapshots for every affected table.
7. Re-run source-to-target and cross-table reconciliation.
8. Record replay run ID, original run ID, manifest list, code version, table snapshots, and quality results.
9. Write/repair success markers only after verification.

### 8.3 Targeted Iceberg table rebuild

Use this path when one curated table is damaged but its retained Bronze lineage is complete.

1. Determine the table's full source dependency set and replay boundary.
2. Create a staging table or versioned namespace; do not overwrite the known-good table during initial rebuild.
3. Reprocess the complete required Bronze history or a formally proven incremental boundary.
4. Run schema, key, null, deduplication, history, and reconciliation checks.
5. Rebuild dependent Gold outputs when their source table changes.
6. Compare staging outputs with source and expected analytical results.
7. Switch the catalog/query reference using the documented deployment method.
8. Retain the prior namespace until the new table has been verified and the rollback window has elapsed.

### 8.4 Full target rebuild

Use when multiple tables are inconsistent, connector state was reset, or processing semantics changed incompatibly.

1. Stop new ingestion only if the rebuild requires a stable cutoff; otherwise record a precise manifest cutoff and continue landing new Bronze data separately.
2. Select a complete Bronze generation and record all manifest checksums.
3. Create new versioned Silver/Gold namespaces or table names.
4. Replay snapshot and CDC history in the documented order.
5. Respect per-topic partition order and cross-topic dependency rules.
6. Run all data-quality and reconciliation tests.
7. Compare business totals and expected row counts with the trusted baseline.
8. Switch Glue Catalog/query references only after approval.
9. Retain the old tables and control state for rollback until validation is complete.
10. Document any historical limitations or missing intervals.

### 8.5 Connector re-snapshot procedure

A new snapshot is a controlled source recovery operation, not an ordinary retry.

1. Pause the transaction simulator and affected processing runs.
2. Record the last trusted Bronze manifest per topic/partition and latest trusted source position.
3. Decide whether the new snapshot will be stored in a new source/ingestion generation.
4. Preserve existing Bronze objects and the prior connector evidence.
5. Reconfigure connector state only using the explicit reset procedure implemented for the project.
6. Run and verify the new snapshot completely.
7. Resume WAL streaming and verify the transition from snapshot to streaming.
8. Build new current-state outputs or reconcile them against the source.
9. Rebuild SCD2 and event-derived history only when complete historical input is available; otherwise document the history boundary.
10. Publish the new table generation only after reconciliation.

## 9. Processing control-state recovery

### 9.1 Control-state locations

The processing design uses control records separate from Bronze payloads and Iceberg data:

```text
control/
  processing_runs/<run_id>.json
  processing_inputs/<run_id>.json
  processed_batches/<batch_id>/<processing_contract_version>.json
  failed_batches/<batch_id>/<processing_contract_version>.json
  quarantine/<run_id>/<topic>/<reason>/...
  quality_results/<run_id>.json
```

### 9.2 Control-state rules

- Control records are idempotent and versioned.
- `SUCCEEDED` is written only after Silver, Gold, and quality stages are verified.
- A `FAILED` record must retain failure category, stage, run ID, processing contract version, and retry context.
- A stale `CLAIMED` run must not be reclaimed until its Spark/Glue job is confirmed stopped and its table commits are inspected.
- A control marker must never be used to assume that an Iceberg table did or did not commit.
- If a control record is missing but Iceberg snapshots show commits, reconstruct the processing status from immutable run inputs and commit evidence before rerunning.

### 9.3 Recovering a lost Airflow task state

1. Recover the run ID and frozen input list from Airflow logs, project control records, or the recorded run evidence.
2. Inspect external Spark/Glue job state.
3. Inspect Iceberg table snapshots and commit metadata.
4. Rebuild a truthful control-state record with the recovered facts and explicit `reconstructed=true` metadata.
5. Re-run only incomplete or unverified stages.
6. Run quality/reconciliation before setting `SUCCEEDED`.

## 10. Backup, persistence, and retention

### 10.1 Local Docker volumes

The following state must survive ordinary container restarts/recreation:

| State | Must persist? | Why |
|---|---|---|
| PostgreSQL source data and WAL/replication state | Yes | Source rows, logical slot continuity, and snapshot/streaming position |
| Kafka broker data | Yes | Retained CDC records and offsets stored by the broker |
| Kafka Connect internal topics | Yes | Connector configuration/offset/status state depending on deployment setup |
| MinIO bucket data | Yes | Bronze payloads, manifests, and local Iceberg files |
| Airflow metadata database | Yes | DAG/task state and run history |
| Application logs/evidence | Retain as configured | Incident investigation and recovery evidence |

A `docker compose down` operation may preserve named volumes; a volume-removal command does not. The exact effect must be reviewed before execution.

### 10.2 AWS persistent data

- Bronze S3 objects and manifests are the raw replay boundary.
- Iceberg data and metadata files must be retained consistently.
- Glue Data Catalog references must remain aligned with Iceberg metadata locations.
- Terraform state must be stored and access-controlled according to the deployment design.
- S3 lifecycle expiration must not shorten the declared Bronze replay window.

### 10.3 Retention policy

The implementation must define explicit, configurable values for:

- PostgreSQL WAL/replication-slot operational headroom.
- Kafka topic retention time/size.
- Bronze raw-event retention.
- Iceberg snapshot retention and orphan-file cleanup.
- Processing control/audit metadata retention.
- Logs and test evidence retention.

Do not choose production retention values by guesswork. For this demonstration environment, set values based on the expected demonstration/replay window and available disk/budget. Record the actual settings in `.env.example`, deployment configuration, and benchmark evidence.

### 10.4 Backup/restore test expectations

At minimum, test and document:

- Local PostgreSQL volume persistence across container restart.
- Kafka topic/offset persistence across broker restart.
- Debezium connector resume with persistent Connect and slot state.
- MinIO Bronze object and manifest persistence across restart.
- Iceberg table readability after the processing runtime restarts.
- Restore/replay from retained Bronze into a clean target namespace.
- Terraform state availability before infrastructure changes.

The project does not claim a backup is valid until a restore or replay test has succeeded.

## 11. Monitoring and recovery triggers

The following signals should trigger investigation before they become data-loss risks.

| Component | Signal | Why it matters | Initial response |
|---|---|---|---|
| PostgreSQL | Database unavailable / disk pressure | Source transactions or WAL retention may be affected | Restore DB and check volume capacity |
| PostgreSQL | Replication-slot retained WAL increasing | Connector is behind; source disk can fill | Check Connect/Kafka availability and slot lag |
| Debezium | Connector/task not running | Source changes are not being published | Inspect task trace and dependencies |
| Kafka | Broker/partition unavailable | CDC transport is blocked | Restore broker and verify partitions |
| Kafka | Consumer lag increasing | Bronze capture is behind | Check writer health and storage writes |
| Kafka | Earliest offset moves beyond required consumer offset | Potential unrecoverable transport gap | Stop and classify data-gap risk |
| Bronze writer | Upload or manifest failures | No safe offset progression | Keep offsets uncommitted; repair storage/writer |
| Object storage | Capacity, permission, checksum or request failures | Bronze durability may be compromised | Restore access/capacity and validate objects |
| Processing | Oldest pending manifest age increasing | Analytics freshness is degrading | Inspect Airflow/Spark backlog |
| Iceberg | Commit failures or metadata errors | Curated tables may be incomplete | Inspect snapshots before retry |
| Data quality | Reconciliation mismatch | Possible loss, duplicate or transformation error | Block success and investigate |
| Airflow | Repeated task failures / stale leases | Processing may be stuck or concurrent | Inspect external jobs and control state |
| Glue | Job failures or duration increase | Cloud processing is degraded | Inspect CloudWatch logs and permissions |
| Athena | Query failures / high bytes scanned | Catalog or analytics issue / cost risk | Validate metadata and query design |

Thresholds should be configured after baseline measurements. This document intentionally does not invent numeric alert thresholds or SLOs.

## 12. Failure-injection and acceptance test matrix

These tests extend `TESTING_STRATEGY.md`. They should be automated where practical and manually documented for AWS integration tests.

| ID | Injected failure | Required recovery result | Evidence |
|---|---|---|---|
| FR-001 | PostgreSQL container restart | Source rows and logical slot persist; connector resumes | DB counts, slot state, connector status |
| FR-002 | Debezium/Connect restart | Connector resumes from persisted position without unintended snapshot | Connector status, topic offsets, snapshot state |
| FR-003 | Kafka broker restart | Topics/records/offsets persist according to configured volume and broker setup | Topic descriptions, group offsets, record check |
| FR-004 | Bronze writer killed before upload | Affected Kafka offset is not committed | Group offset and writer log |
| FR-005 | Bronze writer killed after object write, before manifest | Object is not processable; no offset commit | Orphan object, absent manifest, group offset |
| FR-006 | Bronze writer killed after manifest, before offset commit | Redelivery may occur; curated result remains correct | Manifest, replay logs, Silver/Gold reconciliation |
| FR-007 | Object checksum changed | Manifest validation blocks processing | Checksum failure and no success marker |
| FR-008 | MinIO/S3 write denied | Writer does not commit affected offsets | Storage error and Kafka group offset |
| FR-009 | Spark fails before commit | Same frozen input can be retried | No partial target write or success marker |
| FR-010 | Spark fails after one table commit | Retry safely completes remaining tables | Per-table Iceberg snapshots and reconciliation |
| FR-011 | Failure between SCD2 close/insert | Customer history is repaired deterministically | One-current-row and interval tests |
| FR-012 | Airflow task dies after Iceberg commit | Rerun verifies existing commit and remains idempotent | Task rerun, snapshots, result counts |
| FR-013 | Two processing runs overlap | Second run waits/fails fast; no conflicting commits | Lease/run state and table history |
| FR-014 | Glue Catalog temporarily unavailable | Retry succeeds without false batch success | Glue logs, catalog tables, success marker |
| FR-015 | Kafka retention window exceeded | Data gap is detected and reported; no silent success | Earliest/latest offsets and reconciliation |
| FR-016 | Replication slot invalidated | Controlled re-snapshot/reconciliation path is followed | New generation, source counts, documented history boundary |
| FR-017 | Connector reset republishes source rows at new Kafka offsets | `event_id` limitation is detected; duplicates do not silently corrupt history | Source metadata, duplicate analysis, rebuild/reconcile evidence |
| FR-018 | Full target rebuild from Bronze | New namespace reconciles before catalog/query switch | Manifest list, table snapshots, query comparisons |

### Acceptance criteria

Recovery implementation is acceptable for the MVP when:

- Every critical failure in this matrix has a documented procedure.
- No failed Bronze object/manifest write advances Kafka offsets past unpersisted records.
- No invalid or incomplete manifest is processed.
- A replay can create raw duplicates without creating duplicate logical facts/current-state records.
- SCD Type 2 replay preserves exactly one current version and non-overlapping intervals.
- Partial multi-table Iceberg commits are detected and safely completed or rebuilt.
- A failed quality/reconciliation check prevents the success marker.
- A Kafka-retention or source-history gap is reported honestly rather than represented as successful recovery.
- Local persistence and Bronze replay have been tested at least once.
- AWS recovery claims are limited to the AWS tests actually executed.

## 13. Operational commands and safe-use rules

This section gives command patterns, not guarantees that every service name or Compose profile has already been implemented. Confirm service names in the actual `compose.yaml`/`docker-compose.yml` before running commands.

### 13.1 Inspect service state

```bash
# Review services and their current state

docker compose ps

# Read logs without deleting state

docker compose logs --tail=200 <service>

# Follow logs during a controlled restart

docker compose logs -f <service>
```

### 13.2 Restart one service without removing volumes

```bash
docker compose restart <service>
```

Restart only after capturing logs and confirming the dependency order. A restart is not a substitute for checking offsets, slots, and Iceberg commits.

### 13.3 Validate Compose configuration

```bash
docker compose config --quiet
```

### 13.4 Review local volumes before destructive cleanup

```bash
docker volume ls

docker compose down --help
```

Do not run `docker compose down -v`, `docker volume prune`, or manual volume deletion as a routine recovery action. Those actions can destroy the source database, Kafka, Connect, MinIO, Airflow, and local Iceberg state.

### 13.5 AWS checks

Use the configured AWS profile/role and region. Confirm caller identity and region before any mutation:

```bash
aws sts get-caller-identity
aws configure get region
```

For deployment changes, inspect Terraform plans before apply/destroy. Never publish credentials, account-sensitive screenshots, or unredacted configuration.

## 14. Recovery evidence and demonstration

A credible demonstration should show one normal run and at least three deliberate failure/recovery scenarios.

### Recommended demonstration scenarios

**Scenario A — Bronze writer interruption**

1. Generate a known source update in PostgreSQL.
2. Stop the Bronze writer at a controlled point before manifest publication.
3. Show that the Kafka offset was not committed and the incomplete object is not processable.
4. Restart the writer and show a valid manifest is produced.
5. Run processing and show one logical update in Silver/Gold.

**Scenario B — Processing interruption after a table commit**

1. Select a frozen set of Bronze manifests.
2. Allow one Silver table to commit, then force a failure before the remaining tables/Gold stage complete.
3. Show that the run is not marked successful.
4. Retry with the same frozen inputs.
5. Show safe completion, no duplicate logical rows, and passing reconciliation.

**Scenario C — SCD Type 2 replay**

1. Update a customer's tracked attribute.
2. Process the event and capture the version rows.
3. Replay the same Bronze manifest set.
4. Show that no duplicate version is created and exactly one version remains current.

### Evidence checklist

- Architecture/data-flow diagram.
- Test ID and run ID.
- Source SQL used to create the test change.
- Kafka topic/partition/offset evidence.
- Bronze object and manifest sample with checksum.
- Writer offset state before/after recovery.
- Airflow task state and frozen manifest list.
- Iceberg snapshots before/after.
- Source-to-Silver reconciliation output.
- SCD2/current-state and Gold aggregate validation.
- Short screen recording showing the failure and recovery.

Do not edit screenshots or logs to imply a test passed when it did not. Label unimplemented scenarios as planned, not completed.

## 15. Post-incident review

After every SEV-1 or SEV-2 incident, and after any failure-injection test, record:

1. What happened and which component failed?
2. What data interval, source entities, partitions, manifests, or tables were affected?
3. Which durable boundary contained the latest trustworthy state?
4. Was any data lost, duplicated, delayed, or reconstructed from a snapshot?
5. Which recovery action restored correctness?
6. Which reconciliation checks passed or failed?
7. Did the incident expose an architecture or implementation gap?
8. What automated test or monitoring signal will prevent recurrence?

Follow-up actions should be specific and testable. Examples include adding a checksum check, preventing a premature offset commit, surfacing replication-slot lag, adding a missing SCD2 replay test, or documenting a new connector-reset boundary.

## 16. Recovery ownership by component

| Component | Primary operational responsibility | Recovery owner in this project |
|---|---|---|
| PostgreSQL source | Source data, schema, WAL/slot health | Data platform developer |
| Debezium / Kafka Connect | CDC capture and connector state | Data platform developer |
| Kafka | Event retention, partitions, offsets | Data platform developer |
| Bronze writer | Immutable landing and safe offset progression | Application/data engineering code owner |
| MinIO / S3 | Object and manifest durability | Infrastructure/data platform owner |
| Spark / Iceberg | Curated table correctness and idempotency | Data processing code owner |
| Airflow | Scheduling, retries, run state | Workflow code owner |
| Glue / Catalog / Athena | AWS processing and query integration | AWS deployment owner |
| Terraform | Reproducible infrastructure and state | Infrastructure code owner |

For a single-developer project, these roles may all be performed by the same person. The table clarifies which responsibility is being exercised during an operational demonstration.

## 17. Design decisions and limitations

1. **At-least-once, not exactly-once:** cross-system atomicity is not implemented.
2. **Immutable Bronze:** raw payloads and published manifests are not modified during ordinary recovery.
3. **Manifest-gated processing:** object existence alone is insufficient.
4. **Offset after durability:** Kafka offsets advance only after data and manifest writes succeed.
5. **Event identity boundary:** topic/partition/offset identifies a transport record, not a universal source-change identity.
6. **Idempotent target writes:** Silver/Gold processing must tolerate replay.
7. **Per-table Iceberg commits:** partial multi-table state is possible and explicitly recovered.
8. **Snapshot history limitation:** a new source snapshot cannot reconstruct changes not retained elsewhere.
9. **Retention dependency:** recovery is bounded by PostgreSQL WAL, Kafka retention, and Bronze retention.
10. **No unverified RPO/RTO:** operational targets must be measured before being claimed.

## 18. Related document responsibilities

| Document | Owns the detailed contract for |
|---|---|
| `PRD.md` | Business requirements, scope, reliability goals, acceptance scenarios |
| `ARCHITECTURE.md` | Components, system boundaries, delivery semantics, high-level recovery matrix |
| `DATABASE_DESIGN.md` | Source schema, CDC identity, Silver/Gold model, SCD2 and inventory semantics |
| `INGESTION_PIPELINE.md` | Snapshot, WAL, Debezium, Kafka, Bronze writer, manifests, and offset protocol |
| `PROCESSING_PIPELINE.md` | Manifest discovery, normalization, deduplication, Iceberg merges, SCD2, Gold and control state |
| `DEPLOYMENT.md` | Docker, volumes, AWS resources, IAM, Terraform, persistence and cleanup |
| `TESTING_STRATEGY.md` | Failure-injection cases, assertions, automated test levels and AWS acceptance tests |
| `README.md` | Project overview, setup entry point, status and documentation index |
| `FAILURE_RECOVERY.md` | Operational incident workflow, safe recovery procedures, replay/rebuild decisions and evidence |

## 19. Definition of done

This runbook is considered implemented (not merely documented) when:

- [ ] All critical components have observable health/status checks.
- [ ] PostgreSQL, Kafka, Connect, MinIO, and Airflow state persists across normal restarts.
- [ ] Bronze writer failpoints cover object-write and manifest-write boundaries.
- [ ] Kafka offsets are verified not to advance before durable manifests.
- [ ] Manifest validation blocks invalid/missing/corrupt objects.
- [ ] Processing records frozen input manifests and a processing contract version.
- [ ] Iceberg snapshot inspection is available for recovery decisions.
- [ ] Partial multi-table commits can be retried safely.
- [ ] SCD Type 2 and inventory movement replay tests pass.
- [ ] Connector reset/re-snapshot limitations are tested and documented.
- [ ] At least three failure/recovery demonstrations have recorded evidence.
- [ ] Recovery claims are limited to scenarios actually tested.

---

**Document status:** This is the recovery design and operational checklist. Individual procedures become operationally proven only after the corresponding implementation and failure-injection tests have passed.
