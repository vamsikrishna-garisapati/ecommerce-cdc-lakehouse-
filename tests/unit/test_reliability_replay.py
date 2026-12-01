"""Plan-level replay / reliability invariants for M4 (no Spark required)."""

from __future__ import annotations

from ingestion.bronze_writer.wrapper import event_id_for
from processing.deduplication.events import ConflictingEventError, dedupe_by_event_id
from processing.gold.inventory_movements import plan_inventory_movements
from processing.normalization.debezium import CanonicalEvent
from processing.silver.customer_history import customer_version_key, plan_customer_scd2


def _cust(offset: int, op: str, after=None, before=None) -> CanonicalEvent:
    topic = "ecommerce.public.customers"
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
        source_event_timestamp="2026-01-01T00:00:00.000000Z",
        debezium_ts_ms=1_700_000_000_000 + offset,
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
