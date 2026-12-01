"""Unit tests for inventory movement derivation (UT-SIL-012/013)."""

from __future__ import annotations

from ingestion.bronze_writer.wrapper import event_id_for
from processing.gold.inventory_movements import (
    movement_row_from_event,
    plan_inventory_movements,
)
from processing.normalization.debezium import CanonicalEvent, QuarantineRecord


def _inv_event(
    *,
    offset: int,
    op: str,
    after: dict | None = None,
    before: dict | None = None,
    inventory_id: int = 11,
) -> CanonicalEvent:
    topic = "ecommerce.public.inventory"
    return CanonicalEvent(
        event_id=event_id_for(topic, 0, offset),
        source_system="postgres",
        source_database="ecommerce",
        source_schema="public",
        source_table="inventory",
        business_key_json=f'{{"inventory_id":{inventory_id}}}',
        op=op,
        before_json=None,
        after_json=None,
        source_lsn=str(offset),
        source_tx_id=str(offset),
        source_event_timestamp="2026-01-01T00:00:00.000000Z",
        debezium_ts_ms=1_700_000_000_000,
        topic=topic,
        partition=0,
        offset=offset,
        kafka_timestamp=None,
        ingested_at="2026-01-01T00:00:02Z",
        manifest_id="m1",
        is_tombstone=False,
        normalizer_version="1.0.0",
        business_key_value=inventory_id,
        after=after,
        before=before,
    )


def test_update_delta_equals_after_minus_before():
    before = {
        "inventory_id": 11,
        "product_id": 1,
        "warehouse_code": "WH-001",
        "quantity_on_hand": 100,
        "quantity_reserved": 10,
    }
    after = {**before, "quantity_on_hand": 90, "quantity_reserved": 15}
    row = movement_row_from_event(_inv_event(offset=1, op="u", before=before, after=after))
    assert isinstance(row, dict)
    assert row["event_type"] == "UPDATE"
    assert row["delta_quantity_on_hand"] == -10
    assert row["delta_quantity_reserved"] == 5
    assert row["previous_quantity_on_hand"] == 100
    assert row["new_quantity_on_hand"] == 90


def test_snapshot_zero_delta():
    after = {
        "inventory_id": 11,
        "product_id": 1,
        "warehouse_code": "WH-001",
        "quantity_on_hand": 50,
        "quantity_reserved": 5,
    }
    row = movement_row_from_event(_inv_event(offset=1, op="r", after=after))
    assert isinstance(row, dict)
    assert row["event_type"] == "SNAPSHOT"
    assert row["delta_quantity_on_hand"] == 0
    assert row["new_quantity_on_hand"] == 50


def test_insert_initial_quantities():
    after = {
        "inventory_id": 11,
        "product_id": 1,
        "warehouse_code": "WH-001",
        "quantity_on_hand": 20,
        "quantity_reserved": 0,
    }
    row = movement_row_from_event(_inv_event(offset=1, op="c", after=after))
    assert isinstance(row, dict)
    assert row["event_type"] == "INSERT"
    assert row["delta_quantity_on_hand"] == 20


def test_update_missing_before_quarantines():
    after = {
        "inventory_id": 11,
        "product_id": 1,
        "warehouse_code": "WH-001",
        "quantity_on_hand": 20,
        "quantity_reserved": 0,
    }
    result = movement_row_from_event(_inv_event(offset=1, op="u", before=None, after=after))
    assert isinstance(result, QuarantineRecord)
    assert result.reason_code == "inventory_missing_before_image"


def test_movement_replay_same_event_id_in_plan():
    after = {
        "inventory_id": 11,
        "product_id": 1,
        "warehouse_code": "WH-001",
        "quantity_on_hand": 20,
        "quantity_reserved": 0,
    }
    e = _inv_event(offset=1, op="c", after=after)
    plan = plan_inventory_movements([e, e])
    assert len(plan.rows) == 1
    assert plan.rows[0]["event_id"] == e.event_id


def test_delete_movement():
    before = {
        "inventory_id": 11,
        "product_id": 1,
        "warehouse_code": "WH-001",
        "quantity_on_hand": 8,
        "quantity_reserved": 1,
    }
    row = movement_row_from_event(_inv_event(offset=3, op="d", before=before))
    assert isinstance(row, dict)
    assert row["event_type"] == "DELETE"
    assert row["previous_quantity_on_hand"] == 8
    assert row["new_quantity_on_hand"] is None
    assert row["delta_quantity_on_hand"] == -8
