"""Normalize Bronze transport wrappers into canonical CDC events."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime
from typing import Any

from processing import NORMALIZER_VERSION
from processing.normalization.types import parse_timestamp_utc, timestamp_to_iso
from processing.table_specs import ALLOWED_OPS, SOURCE_TABLES


@dataclass(frozen=True)
class CanonicalEvent:
    event_id: str
    source_system: str
    source_database: str
    source_schema: str
    source_table: str
    business_key_json: str
    op: str
    before_json: str | None
    after_json: str | None
    source_lsn: str | None
    source_tx_id: str | None
    source_event_timestamp: str | None
    debezium_ts_ms: int | None
    topic: str
    partition: int
    offset: int
    kafka_timestamp: str | None
    ingested_at: str
    manifest_id: str
    is_tombstone: bool
    normalizer_version: str
    # Parsed business key value for merges (nullable when unrecoverable).
    business_key_value: int | None = None
    # Row image retained for Silver staging (dict JSON already stringified above).
    after: dict[str, Any] | None = field(default=None, repr=False, compare=False)
    before: dict[str, Any] | None = field(default=None, repr=False, compare=False)

    def to_row(self) -> dict[str, Any]:
        row = asdict(self)
        row.pop("after", None)
        row.pop("before", None)
        return row


@dataclass(frozen=True)
class QuarantineRecord:
    reason_code: str
    message: str
    event_id: str | None
    topic: str | None
    partition: int | None
    offset: int | None
    manifest_id: str
    raw_wrapper: dict[str, Any]


def _canonical_business_key_json(key_obj: Any, business_key: str) -> str | None:
    if not isinstance(key_obj, dict):
        return None
    if business_key not in key_obj or key_obj[business_key] is None:
        return None
    # Stable single-key JSON (sorted keys for future composite keys).
    payload = {business_key: key_obj[business_key]}
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=False)


def _business_key_value(key_obj: Any, business_key: str) -> int | None:
    if not isinstance(key_obj, dict):
        return None
    value = key_obj.get(business_key)
    if value is None:
        return None
    return int(value)


def _extract_key(
    wrapper: dict[str, Any],
    payload: dict[str, Any] | None,
    business_key: str,
    op: str,
) -> tuple[str | None, int | None, str | None]:
    """Return (business_key_json, business_key_value, error_reason)."""
    key_obj = wrapper.get("key")
    bk_json = _canonical_business_key_json(key_obj, business_key)
    bk_val = _business_key_value(key_obj, business_key)
    if bk_json is not None:
        return bk_json, bk_val, None

    # Fallback: before image for deletes; after for others.
    image = None
    if payload is not None:
        if op == "d":
            image = payload.get("before")
        else:
            image = payload.get("after") or payload.get("before")
    if isinstance(image, dict) and business_key in image and image[business_key] is not None:
        bk_json = _canonical_business_key_json(image, business_key)
        bk_val = _business_key_value(image, business_key)
        return bk_json, bk_val, None
    return None, None, "missing_business_key"


def _source_lsn(source: dict[str, Any]) -> str | None:
    if "lsn" not in source or source["lsn"] is None:
        return None
    return str(source["lsn"])


def _source_tx_id(source: dict[str, Any]) -> str | None:
    if "txId" not in source or source["txId"] is None:
        return None
    return str(source["txId"])


def _source_event_ts(source: dict[str, Any], payload: dict[str, Any]) -> str | None:
    for candidate in (source.get("ts_ms"), payload.get("ts_ms")):
        try:
            ts = parse_timestamp_utc(candidate)
        except (TypeError, ValueError):
            continue
        if ts is not None:
            return timestamp_to_iso(ts)
    return None


def normalize_wrapper(
    wrapper: dict[str, Any],
    *,
    manifest_id: str,
    source_system: str = "postgres",
) -> CanonicalEvent | QuarantineRecord:
    """Convert one Bronze JSONL wrapper into a canonical event or quarantine."""
    ingestion = wrapper.get("ingestion")
    if not isinstance(ingestion, dict):
        return QuarantineRecord(
            reason_code="missing_ingestion",
            message="wrapper missing ingestion metadata",
            event_id=None,
            topic=None,
            partition=None,
            offset=None,
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    event_id = ingestion.get("event_id")
    topic = ingestion.get("topic")
    partition = ingestion.get("partition")
    offset = ingestion.get("offset")
    ingested_at = ingestion.get("ingested_at")
    is_tombstone = bool(ingestion.get("is_tombstone", False))
    kafka_ts = ingestion.get("kafka_timestamp")

    if not event_id or topic is None or partition is None or offset is None or not ingested_at:
        return QuarantineRecord(
            reason_code="incomplete_ingestion",
            message="ingestion missing event_id/topic/partition/offset/ingested_at",
            event_id=event_id if isinstance(event_id, str) else None,
            topic=topic if isinstance(topic, str) else None,
            partition=int(partition) if isinstance(partition, int) else None,
            offset=int(offset) if isinstance(offset, int) else None,
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    if is_tombstone or wrapper.get("payload") is None:
        # Transport-only tombstone: preserve identity, no Silver application.
        source_table = topic.rsplit(".", 1)[-1] if isinstance(topic, str) else "unknown"
        key_obj = wrapper.get("key")
        bk_json = None
        bk_val = None
        if source_table in SOURCE_TABLES and isinstance(key_obj, dict):
            bk_json = _canonical_business_key_json(
                key_obj, SOURCE_TABLES[source_table].business_key
            )
            bk_val = _business_key_value(
                key_obj, SOURCE_TABLES[source_table].business_key
            )
        return CanonicalEvent(
            event_id=str(event_id),
            source_system=source_system,
            source_database="",
            source_schema="",
            source_table=source_table,
            business_key_json=bk_json or "{}",
            op="tombstone",
            before_json=None,
            after_json=None,
            source_lsn=None,
            source_tx_id=None,
            source_event_timestamp=None,
            debezium_ts_ms=None,
            topic=str(topic),
            partition=int(partition),
            offset=int(offset),
            kafka_timestamp=kafka_ts if isinstance(kafka_ts, str) else None,
            ingested_at=str(ingested_at),
            manifest_id=manifest_id,
            is_tombstone=True,
            normalizer_version=NORMALIZER_VERSION,
            business_key_value=bk_val,
            after=None,
            before=None,
        )

    payload = wrapper.get("payload")
    if not isinstance(payload, dict):
        return QuarantineRecord(
            reason_code="invalid_payload",
            message="payload is not a Debezium envelope object",
            event_id=str(event_id),
            topic=str(topic),
            partition=int(partition),
            offset=int(offset),
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    op = payload.get("op")
    if op not in ALLOWED_OPS - {"tombstone"}:
        return QuarantineRecord(
            reason_code="unsupported_op",
            message=f"unsupported Debezium op {op!r}",
            event_id=str(event_id),
            topic=str(topic),
            partition=int(partition),
            offset=int(offset),
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    source = payload.get("source")
    if not isinstance(source, dict):
        return QuarantineRecord(
            reason_code="missing_source",
            message="Debezium envelope missing source block",
            event_id=str(event_id),
            topic=str(topic),
            partition=int(partition),
            offset=int(offset),
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    source_table = source.get("table")
    source_schema = source.get("schema") or "public"
    source_database = source.get("db") or ""
    if source_table not in SOURCE_TABLES:
        return QuarantineRecord(
            reason_code="unknown_source_table",
            message=f"unsupported source table {source_table!r}",
            event_id=str(event_id),
            topic=str(topic),
            partition=int(partition),
            offset=int(offset),
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    spec = SOURCE_TABLES[source_table]
    bk_json, bk_val, key_err = _extract_key(wrapper, payload, spec.business_key, str(op))
    if key_err is not None:
        return QuarantineRecord(
            reason_code=key_err,
            message="could not recover business key from Kafka key or images",
            event_id=str(event_id),
            topic=str(topic),
            partition=int(partition),
            offset=int(offset),
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    before = payload.get("before") if isinstance(payload.get("before"), dict) else None
    after = payload.get("after") if isinstance(payload.get("after"), dict) else None

    if op in {"r", "c", "u"} and after is None:
        return QuarantineRecord(
            reason_code="missing_after_image",
            message=f"op={op} requires after image",
            event_id=str(event_id),
            topic=str(topic),
            partition=int(partition),
            offset=int(offset),
            manifest_id=manifest_id,
            raw_wrapper=wrapper,
        )

    debezium_ts_ms = payload.get("ts_ms")
    if debezium_ts_ms is not None:
        try:
            debezium_ts_ms = int(debezium_ts_ms)
        except (TypeError, ValueError):
            debezium_ts_ms = None

    return CanonicalEvent(
        event_id=str(event_id),
        source_system=source_system,
        source_database=str(source_database),
        source_schema=str(source_schema),
        source_table=str(source_table),
        business_key_json=bk_json or "{}",
        op=str(op),
        before_json=json.dumps(before, separators=(",", ":"), ensure_ascii=False)
        if before is not None
        else None,
        after_json=json.dumps(after, separators=(",", ":"), ensure_ascii=False)
        if after is not None
        else None,
        source_lsn=_source_lsn(source),
        source_tx_id=_source_tx_id(source),
        source_event_timestamp=_source_event_ts(source, payload),
        debezium_ts_ms=debezium_ts_ms,
        topic=str(topic),
        partition=int(partition),
        offset=int(offset),
        kafka_timestamp=kafka_ts if isinstance(kafka_ts, str) else None,
        ingested_at=str(ingested_at),
        manifest_id=manifest_id,
        is_tombstone=False,
        normalizer_version=NORMALIZER_VERSION,
        business_key_value=bk_val,
        after=after,
        before=before,
    )


def parse_ingested_at(value: str) -> datetime:
    ts = parse_timestamp_utc(value)
    if ts is None:
        raise ValueError(f"invalid ingested_at {value!r}")
    return ts
