"""Idempotent control markers under the control/ object-store prefix."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

from ingestion.bronze_writer.object_store import ObjectStore

logger = logging.getLogger(__name__)


def _now_iso() -> str:
    return datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def processed_batch_key(
    control_prefix: str, batch_id: str, contract_version: str
) -> str:
    base = control_prefix.strip("/")
    return f"{base}/processed_batches/{batch_id}/{contract_version}.json"


def list_processed_batch_ids(
    store: ObjectStore,
    *,
    control_prefix: str,
    contract_version: str,
) -> set[str]:
    """Return batch_ids that already have a success marker for this contract version."""
    prefix = f"{control_prefix.strip('/')}/processed_batches/"
    keys = store.list_keys(prefix)
    suffix = f"/{contract_version}.json"
    batch_ids: set[str] = set()
    for key in keys:
        if not key.endswith(suffix):
            continue
        # control/processed_batches/<batch_id>/<version>.json
        parts = key[len(prefix) :].split("/")
        if len(parts) >= 2:
            batch_ids.add(parts[0])
    return batch_ids


def write_processed_batch_marker(
    store: ObjectStore,
    *,
    control_prefix: str,
    batch_id: str,
    contract_version: str,
    run_id: str,
    manifest_key: str,
    source_table: str,
    record_count: int,
) -> str:
    key = processed_batch_key(control_prefix, batch_id, contract_version)
    body = {
        "batch_id": batch_id,
        "processing_contract_version": contract_version,
        "status": "SUCCEEDED",
        "run_id": run_id,
        "manifest_key": manifest_key,
        "source_table": source_table,
        "record_count": record_count,
        "completed_at": _now_iso(),
    }
    payload = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    # Control markers are mutable/idempotent (unlike immutable Bronze objects).
    store.put_mutable(key, payload, content_type="application/json")
    logger.info("wrote_processed_batch_marker key=%s", key)
    return key


def write_run_record(
    store: ObjectStore,
    *,
    control_prefix: str,
    run_id: str,
    record: dict[str, Any],
) -> str:
    key = f"{control_prefix.strip('/')}/processing_runs/{run_id}.json"
    payload = json.dumps(record, indent=2, ensure_ascii=False).encode("utf-8")
    store.put_mutable(key, payload, content_type="application/json")
    logger.info("wrote_run_record key=%s", key)
    return key
