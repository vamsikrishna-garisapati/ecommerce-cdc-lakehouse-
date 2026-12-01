"""Unit tests for Debezium wrapper normalization and dedupe."""

from __future__ import annotations

import pytest

from ingestion.bronze_writer.wrapper import event_id_for
from processing.deduplication.events import (
    ConflictingEventError,
    dedupe_by_event_id,
    latest_per_business_key,
)
from processing.normalization.debezium import QuarantineRecord, normalize_wrapper


def _wrapper(
    *,
    topic: str = "ecommerce.public.customers",
    partition: int = 0,
    offset: int = 1,
    op: str = "c",
    after: dict | None = None,
    before: dict | None = None,
    key: dict | None = None,
    tombstone: bool = False,
) -> dict:
    if after is None and not tombstone and op != "d":
        after = {
            "customer_id": 7,
            "name": "Ada",
            "email": "ada@example.test",
            "city": "Pune",
            "state": "MH",
            "country_code": "IN",
            "is_active": True,
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
        }
    if key is None:
        key = {"customer_id": 7}
    payload = None
    if not tombstone:
        payload = {
            "before": before,
            "after": after,
            "source": {
                "db": "ecommerce",
                "schema": "public",
                "table": "customers",
                "lsn": 12345,
                "txId": 99,
                "ts_ms": 1_700_000_000_000,
            },
            "op": op,
            "ts_ms": 1_700_000_000_100,
        }
    return {
        "payload": payload,
        "key": key,
        "ingestion": {
            "event_id": event_id_for(topic, partition, offset),
            "topic": topic,
            "partition": partition,
            "offset": offset,
            "kafka_timestamp": "2026-01-01T00:00:01Z",
            "ingested_at": "2026-01-01T00:00:02Z",
            "is_tombstone": tombstone,
            "writer_version": "1.0.0",
        },
    }


def test_normalize_create_event():
    event = normalize_wrapper(_wrapper(), manifest_id="batch-1")
    assert not isinstance(event, QuarantineRecord)
    assert event.op == "c"
    assert event.source_table == "customers"
    assert event.business_key_json == '{"customer_id":7}'
    assert event.business_key_value == 7
    assert event.source_tx_id == "99"
    assert event.source_lsn == "12345"
    assert event.after["email"] == "ada@example.test"


def test_normalize_delete_uses_key():
    event = normalize_wrapper(
        _wrapper(op="d", after=None, before={"customer_id": 7, "name": "Ada"}),
        manifest_id="batch-1",
    )
    assert not isinstance(event, QuarantineRecord)
    assert event.op == "d"
    assert event.business_key_value == 7


def test_normalize_tombstone():
    event = normalize_wrapper(_wrapper(tombstone=True), manifest_id="batch-1")
    assert not isinstance(event, QuarantineRecord)
    assert event.op == "tombstone"
    assert event.is_tombstone is True


def test_quarantine_unknown_table():
    w = _wrapper(topic="ecommerce.public.unknown")
    w["payload"]["source"]["table"] = "unknown"
    result = normalize_wrapper(w, manifest_id="batch-1")
    assert isinstance(result, QuarantineRecord)
    assert result.reason_code == "unknown_source_table"


def test_dedupe_identical_event_id():
    a = normalize_wrapper(_wrapper(offset=1), manifest_id="b1")
    b = normalize_wrapper(_wrapper(offset=1), manifest_id="b2")
    assert not isinstance(a, QuarantineRecord)
    assert not isinstance(b, QuarantineRecord)
    deduped, removed = dedupe_by_event_id([a, b])
    assert removed == 1
    assert len(deduped) == 1


def test_dedupe_conflict_raises():
    a = normalize_wrapper(_wrapper(offset=1), manifest_id="b1")
    assert not isinstance(a, QuarantineRecord)
    conflicting = normalize_wrapper(_wrapper(offset=1), manifest_id="b2")
    assert not isinstance(conflicting, QuarantineRecord)
    # Force divergent payload while keeping same event_id.
    from dataclasses import replace

    conflicting = replace(conflicting, after_json='{"customer_id":7,"name":"Other"}')
    with pytest.raises(ConflictingEventError):
        dedupe_by_event_id([a, conflicting])


def test_latest_per_key_prefers_higher_offset():
    e1 = normalize_wrapper(_wrapper(offset=1, op="c"), manifest_id="b")
    e2 = normalize_wrapper(
        _wrapper(
            offset=5,
            op="u",
            after={
                "customer_id": 7,
                "name": "Ada Lovelace",
                "email": "ada@example.test",
                "city": "Pune",
                "state": "MH",
                "country_code": "IN",
                "is_active": True,
                "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-02T00:00:00Z",
            },
        ),
        manifest_id="b",
    )
    assert not isinstance(e1, QuarantineRecord)
    assert not isinstance(e2, QuarantineRecord)
    latest = latest_per_business_key([e1, e2])
    assert len(latest) == 1
    assert latest[0].offset == 5
    assert latest[0].after["name"] == "Ada Lovelace"


def test_tombstone_excluded_from_latest():
    create = normalize_wrapper(_wrapper(offset=1), manifest_id="b")
    tomb = normalize_wrapper(_wrapper(offset=2, tombstone=True), manifest_id="b")
    assert not isinstance(create, QuarantineRecord)
    assert not isinstance(tomb, QuarantineRecord)
    latest = latest_per_business_key([create, tomb])
    assert len(latest) == 1
    assert latest[0].op == "c"
