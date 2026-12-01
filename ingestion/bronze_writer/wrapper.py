"""Bronze transport wrapper around raw Debezium / Kafka records."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any


def event_id_for(topic: str, partition: int, offset: int) -> str:
    """Stable SHA256(topic|partition|offset) identity for a Kafka delivery."""
    material = f"{topic}|{partition}|{offset}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def _decode_json_bytes(raw: bytes | None) -> Any:
    if raw is None:
        return None
    if len(raw) == 0:
        return None
    return json.loads(raw.decode("utf-8"))


def kafka_timestamp_iso(timestamp_type: int, timestamp_ms: int) -> str | None:
    """Convert librdkafka timestamp tuple to UTC ISO-8601, or None if absent."""
    # TIMESTAMP_NOT_AVAILABLE == 0 in confluent_kafka
    if timestamp_type == 0 or timestamp_ms < 0:
        return None
    return datetime.fromtimestamp(timestamp_ms / 1000.0, tz=UTC).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def build_wrapper(
    *,
    topic: str,
    partition: int,
    offset: int,
    key_bytes: bytes | None,
    value_bytes: bytes | None,
    kafka_timestamp: str | None,
    ingested_at: str,
    writer_version: str,
) -> dict[str, Any]:
    """Build one JSONL wrapper record. Tombstones keep key and null payload."""
    is_tombstone = value_bytes is None
    payload = None if is_tombstone else _decode_json_bytes(value_bytes)
    key = _decode_json_bytes(key_bytes)
    return {
        "payload": payload,
        "key": key,
        "ingestion": {
            "event_id": event_id_for(topic, partition, offset),
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "kafka_timestamp": kafka_timestamp,
            "ingested_at": ingested_at,
            "is_tombstone": is_tombstone,
            "writer_version": writer_version,
        },
    }


def parse_topic_table(topic: str) -> tuple[str, str]:
    """Derive (schema, table) from topics like ecommerce.public.customers."""
    parts = topic.split(".")
    if len(parts) < 3:
        raise ValueError(f"unexpected CDC topic name: {topic}")
    return parts[-2], parts[-1]


def utc_now_iso() -> str:
    return datetime.now(tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_today() -> str:
    return datetime.now(tz=UTC).strftime("%Y-%m-%d")
