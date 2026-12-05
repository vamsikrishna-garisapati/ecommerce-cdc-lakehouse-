"""Plan-level replay / reliability invariants for M4 (no Spark required)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from ingestion.bronze_writer.wrapper import event_id_for
from processing.deduplication.events import ConflictingEventError, dedupe_by_event_id
from processing.gold.inventory_movements import plan_inventory_movements
from processing.normalization.debezium import CanonicalEvent
from processing.silver.customer_history import (
    CustomerVersion,
    customer_version_key,
    plan_customer_scd2,
)


def _cust(
    offset: int,
    op: str,
    after=None,
    before=None,
    *,
    ts_ms: int | None = None,
) -> CanonicalEvent:
    topic = "ecommerce.public.customers"
    ms = 1_700_000_000_000 + offset if ts_ms is None else ts_ms
    return CanonicalEvent(
        event_id=event_id_for(topic, 0, offset),
        source_system="postgres",
        source_database="ecommerce",
        source_schema="public",
        source_table="customers",
        business_key_json='{"customer_id":1}',
        op=op,
        before_json=None,
        after_json=None,
        source_lsn=str(offset),
        source_tx_id=str(offset),
        source_event_timestamp=datetime.fromtimestamp(ms / 1000, tz=UTC).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        ),
        debezium_ts_ms=ms,
        topic=topic,
        partition=0,
        offset=offset,
        kafka_timestamp=None,
        ingested_at="2026-01-01T00:00:02Z",
        manifest_id="m",
        is_tombstone=False,
        normalizer_version="1.0.0",
        business_key_value=1,
        after=after,
        before=before,
    )


def test_idempotent_scd2_plan_on_full_replay():
    base = {
        "customer_id": 1,
        "name": "A",
        "email": "a@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    events = [
        _cust(1, "r", after=base),
        _cust(2, "u", before=base, after={**base, "city": "Mumbai"}),
    ]
    first = plan_customer_scd2(events, existing_versions=[])
    second = plan_customer_scd2(events, existing_versions=list(first.inserts))
    assert first.inserts
    assert second.inserts == []
    assert second.closes == []
    assert second.skipped_existing == len(events)


def test_idempotent_scd2_replay_with_non_tracked_interleaved():
    """Non-tracked updates leave no source_event_id row; replay must not grow history.

    This is the force-replay failure mode that previously inserted extra SCD2
    rows via scd2_timestamp_adjusted when comparing against a later current.
    """
    base = {
        "customer_id": 1,
        "name": "A",
        "email": "a@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
        "state": "MH",
    }
    t0 = 1_700_000_000_000
    t1 = t0 + 60_000
    t2 = t0 + 120_000
    events = [
        _cust(1, "c", after=base, ts_ms=t0),
        _cust(
            2,
            "u",
            before=base,
            after={**base, "state": "DL"},
            ts_ms=t1,
        ),
        _cust(
            3,
            "u",
            before={**base, "state": "DL"},
            after={**base, "state": "DL", "city": "Mumbai"},
            ts_ms=t2,
        ),
    ]
    first = plan_customer_scd2(events, existing_versions=[])
    assert len(first.inserts) == 2
    assert first.skipped_no_tracked_change == 1
    assert not any(w["code"] == "scd2_timestamp_adjusted" for w in first.warnings)

    # Persist closes the way Iceberg would after apply.
    history: list[CustomerVersion] = []
    closed = {key for key, _ in first.closes}
    for ver in first.inserts:
        row = CustomerVersion(
            customer_version_key=ver.customer_version_key,
            customer_id=ver.customer_id,
            name=ver.name,
            email=ver.email,
            city=ver.city,
            valid_from=ver.valid_from,
            valid_to=ver.valid_to,
            is_current=ver.is_current and ver.customer_version_key not in closed,
            is_deleted=ver.is_deleted,
            source_event_id=ver.source_event_id,
            source_lsn=ver.source_lsn,
            source_timestamp=ver.source_timestamp,
            processed_at=ver.processed_at,
        )
        if row.customer_version_key in closed:
            close_to = next(vt for k, vt in first.closes if k == row.customer_version_key)
            row.valid_to = close_to
            row.is_current = False
        history.append(row)

    replay = plan_customer_scd2(events, existing_versions=history)
    assert replay.inserts == []
    assert replay.closes == []
    assert replay.skipped_existing + replay.skipped_no_tracked_change == len(events)
    assert not any(w["code"] == "scd2_timestamp_adjusted" for w in replay.warnings)

    # Second force-replay remains stable.
    replay2 = plan_customer_scd2(events, existing_versions=history)
    assert replay2.inserts == []
    assert replay2.closes == []


def test_idempotent_scd2_double_replay_same_history_size():
    base = {
        "customer_id": 1,
        "name": "A",
        "email": "a@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    events = [
        _cust(1, "c", after=base, ts_ms=1_700_000_000_000),
        _cust(
            2,
            "u",
            before=base,
            after={**base, "city": "Mumbai"},
            ts_ms=1_700_000_000_000,  # collision → adjusted on first apply
        ),
        _cust(
            3,
            "u",
            before={**base, "city": "Mumbai"},
            after={**base, "city": "Mumbai", "state": "KA"},
            ts_ms=1_700_000_100_000,
        ),
    ]
    first = plan_customer_scd2(events, existing_versions=[])
    assert len(first.inserts) == 2
    assert first.inserts[1].scd2_timestamp_adjusted is True
    assert first.inserts[1].valid_from == first.inserts[0].valid_from + timedelta(
        microseconds=1
    )

    history = list(first.inserts)
    for _ in range(2):
        again = plan_customer_scd2(events, existing_versions=history)
        assert again.inserts == []
        assert again.closes == []


def test_conflicting_duplicate_is_critical():
    e1 = _cust(
        1,
        "c",
        after={
            "customer_id": 1,
            "name": "A",
            "email": "a@example.test",
            "city": "Pune",
        },
    )
    from dataclasses import replace

    e2 = replace(e1, after_json='{"customer_id":1,"name":"B"}')
    try:
        dedupe_by_event_id([e1, e2])
        raised = False
    except ConflictingEventError:
        raised = True
    assert raised


def test_inventory_plan_stable_under_duplicate_delivery():
    topic = "ecommerce.public.inventory"
    after = {
        "inventory_id": 9,
        "product_id": 1,
        "warehouse_code": "WH-001",
        "quantity_on_hand": 5,
        "quantity_reserved": 0,
    }
    e = CanonicalEvent(
        event_id=event_id_for(topic, 0, 3),
        source_system="postgres",
        source_database="ecommerce",
        source_schema="public",
        source_table="inventory",
        business_key_json='{"inventory_id":9}',
        op="c",
        before_json=None,
        after_json=None,
        source_lsn="3",
        source_tx_id="3",
        source_event_timestamp="2026-01-01T00:00:00.000000Z",
        debezium_ts_ms=1_700_000_000_000,
        topic=topic,
        partition=0,
        offset=3,
        kafka_timestamp=None,
        ingested_at="2026-01-01T00:00:02Z",
        manifest_id="m",
        is_tombstone=False,
        normalizer_version="1.0.0",
        business_key_value=9,
        after=after,
        before=None,
    )
    plan = plan_inventory_movements([e, e, e])
    assert len(plan.rows) == 1


def test_version_key_stable_for_same_event():
    assert customer_version_key(1, "evt") == customer_version_key(1, "evt")
