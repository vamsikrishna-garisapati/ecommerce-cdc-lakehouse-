"""Bounded Bronze → Silver/Gold processing run."""

from __future__ import annotations

import logging
import uuid
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from ingestion.bronze_writer.object_store import S3ObjectStore
from processing.config import ProcessingConfig
from processing.control.markers import (
    list_processed_batch_ids,
    write_processed_batch_marker,
    write_run_record,
)
from processing.deduplication.events import (
    ConflictingEventError,
    dedupe_by_event_id,
    latest_per_business_key,
)
from processing.discovery.manifests import (
    ValidatedManifest,
    discover_and_validate_manifests,
    read_bronze_wrappers,
)
from processing.gold.facts import (
    ensure_gold_tables,
    refresh_fact_orders,
    refresh_fact_payments,
)
from processing.normalization.debezium import (
    CanonicalEvent,
    QuarantineRecord,
    normalize_wrapper,
)
from processing.silver.current_state import ensure_silver_tables, merge_current_state
from processing.silver.staging import staging_row_from_event
from processing.spark.session import build_spark_session
from processing.table_specs import SOURCE_TABLES

logger = logging.getLogger(__name__)


def _object_store(cfg: ProcessingConfig) -> S3ObjectStore:
    return S3ObjectStore.from_settings(
        endpoint_url=cfg.object_store_endpoint,
        region=cfg.object_store_region,
        access_key=cfg.object_store_access_key,
        secret_key=cfg.object_store_secret_key,
        bucket=cfg.bronze_bucket,
    )


def normalize_manifests(
    manifests: list[ValidatedManifest],
) -> tuple[list[CanonicalEvent], list[QuarantineRecord]]:
    events: list[CanonicalEvent] = []
    quarantine: list[QuarantineRecord] = []
    for man in manifests:
        wrappers = read_bronze_wrappers(man.data_bytes)
        for wrapper in wrappers:
            result = normalize_wrapper(wrapper, manifest_id=man.batch_id)
            if isinstance(result, QuarantineRecord):
                quarantine.append(result)
            else:
                events.append(result)
    return events, quarantine


def run_processing(cfg: ProcessingConfig | None = None) -> dict[str, Any]:
    """Execute one bounded processing run. Returns a summary dict."""
    cfg = cfg or ProcessingConfig.from_env()
    run_id = datetime.now(tz=UTC).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    store = _object_store(cfg)

    skip: set[str] = set()
    if not cfg.force_replay:
        skip = list_processed_batch_ids(
            store,
            control_prefix=cfg.control_prefix,
            contract_version=cfg.processing_contract_version,
        )

    manifests = discover_and_validate_manifests(
        store,
        bronze_prefix=cfg.bronze_prefix,
        max_manifests=cfg.max_manifests,
        skip_batch_ids=skip,
    )
    logger.info(
        "discovered_manifests selected=%s skipped_processed=%s force_replay=%s",
        len(manifests),
        len(skip),
        cfg.force_replay,
    )

    summary: dict[str, Any] = {
        "run_id": run_id,
        "processing_contract_version": cfg.processing_contract_version,
        "manifests_selected": len(manifests),
        "manifests_skipped_processed": len(skip),
        "force_replay": cfg.force_replay,
        "records_read": 0,
        "records_valid": 0,
        "records_quarantined": 0,
        "events_deduplicated": 0,
        "silver_tables": {},
        "gold_tables": {},
        "status": "STARTED",
    }

    if not manifests:
        summary["status"] = "SUCCEEDED_EMPTY"
        write_run_record(
            store,
            control_prefix=cfg.control_prefix,
            run_id=run_id,
            record=summary,
        )
        return summary

    events, quarantine = normalize_manifests(manifests)
    summary["records_read"] = len(events) + len(quarantine)
    summary["records_valid"] = len(events)
    summary["records_quarantined"] = len(quarantine)
    if quarantine:
        # Soft warn for MVP; critical quarantine rates can fail later.
        logger.warning("quarantined_records count=%s", len(quarantine))
        for q in quarantine[:20]:
            logger.warning(
                "quarantine reason=%s event_id=%s message=%s",
                q.reason_code,
                q.event_id,
                q.message,
            )

    try:
        deduped, dup_count = dedupe_by_event_id(events)
    except ConflictingEventError:
        summary["status"] = "FAILED"
        summary["failure"] = "conflicting_event_id"
        write_run_record(
            store,
            control_prefix=cfg.control_prefix,
            run_id=run_id,
            record=summary,
        )
        raise
    summary["events_deduplicated"] = dup_count
    latest = latest_per_business_key(deduped)

    # Stage rows per source table.
    staged: dict[str, list[dict[str, Any]]] = defaultdict(list)
    processed_at = datetime.now(tz=UTC)
    for event in latest:
        if event.source_table not in SOURCE_TABLES:
            continue
        row = staging_row_from_event(event, processed_at=processed_at)
        if row is not None:
            staged[event.source_table].append(row)

    spark = build_spark_session(cfg)
    try:
        ensure_silver_tables(spark, cfg.iceberg_catalog_name)
        ensure_gold_tables(spark, cfg.iceberg_catalog_name)

        for table, rows in staged.items():
            merged = merge_current_state(
                spark, cfg.iceberg_catalog_name, table, rows
            )
            silver_name = SOURCE_TABLES[table].silver_table
            count = spark.table(
                f"{cfg.iceberg_catalog_name}.silver.{silver_name}"
            ).count()
            summary["silver_tables"][silver_name] = {
                "staged": merged,
                "row_count": count,
            }

        summary["gold_tables"]["fact_orders"] = {
            "row_count": refresh_fact_orders(spark, cfg.iceberg_catalog_name)
        }
        summary["gold_tables"]["fact_payments"] = {
            "row_count": refresh_fact_payments(spark, cfg.iceberg_catalog_name)
        }
    finally:
        spark.stop()

    for man in manifests:
        write_processed_batch_marker(
            store,
            control_prefix=cfg.control_prefix,
            batch_id=man.batch_id,
            contract_version=cfg.processing_contract_version,
            run_id=run_id,
            manifest_key=man.manifest_key,
            source_table=man.source_table,
            record_count=int(man.manifest.get("record_count", 0)),
        )

    summary["status"] = "SUCCEEDED"
    summary["completed_at"] = datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    write_run_record(
        store,
        control_prefix=cfg.control_prefix,
        run_id=run_id,
        record=summary,
    )
    logger.info("processing_run_complete run_id=%s summary=%s", run_id, summary)
    return summary
