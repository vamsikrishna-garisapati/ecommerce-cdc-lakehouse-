"""Unit tests for customer SCD Type 2 planning (UT-SIL-006..011)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from ingestion.bronze_writer.wrapper import event_id_for
from processing.normalization.debezium import CanonicalEvent
from processing.silver.customer_history import (
    CustomerVersion,
    customer_version_key,
    plan_customer_scd2,
)


def _customer_event(
    *,
    offset: int,
    op: str,
    after: dict | None = None,
    before: dict | None = None,
    customer_id: int = 7,
    ts_ms: int = 1_700_000_000_000,
) -> CanonicalEvent:
    topic = "ecommerce.public.customers"
    eid = event_id_for(topic, 0, offset)
    return CanonicalEvent(
        event_id=eid,
        source_system="postgres",
        source_database="ecommerce",
        source_schema="public",
        source_table="customers",
        business_key_json=f'{{"customer_id":{customer_id}}}',
        op=op,
        before_json=None,
        after_json=None,
        source_lsn=str(offset),
        source_tx_id=str(offset),
        source_event_timestamp=datetime.fromtimestamp(ts_ms / 1000, tz=UTC).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        ),
        debezium_ts_ms=ts_ms,
        topic=topic,
        partition=0,
        offset=offset,
        kafka_timestamp=None,
        ingested_at="2026-01-01T00:00:00Z",
        manifest_id="m1",
        is_tombstone=False,
        normalizer_version="1.0.0",
        business_key_value=customer_id,
        after=after,
        before=before,
    )


def test_version_key_deterministic():
    a = customer_version_key(7, "abc")
    b = customer_version_key(7, "abc")
    assert a == b
    assert a != customer_version_key(8, "abc")


def test_utc_from_spark_timestamp_accepts_unix_micros():
    from processing.silver.customer_history import _utc_from_spark_timestamp

    expected = datetime(2026, 12, 1, 8, 41, 43, 636000, tzinfo=UTC)
    micros = int(expected.timestamp() * 1_000_000)
    ts = _utc_from_spark_timestamp(micros)
    assert ts == expected
    assert ts.utcoffset() == timedelta(0)


def test_tracked_change_closes_and_inserts():
    base = {
        "customer_id": 7,
        "name": "Ada",
        "email": "ada@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    e1 = _customer_event(offset=1, op="r", after=base, ts_ms=1_700_000_000_000)
    e2 = _customer_event(
        offset=2,
        op="u",
        before=base,
        after={**base, "name": "Ada Lovelace", "updated_at": "2026-01-02T00:00:00Z"},
        ts_ms=1_700_000_100_000,
    )
    plan = plan_customer_scd2([e1, e2], existing_versions=[])
    assert len(plan.inserts) == 2
    assert len(plan.closes) == 1
    assert plan.closes[0][0] == plan.inserts[0].customer_version_key
    assert plan.inserts[0].is_current is False
    assert plan.inserts[1].name == "Ada Lovelace"
    assert plan.inserts[1].is_current is True


def test_non_tracked_change_skips_version():
    base = {
        "customer_id": 7,
        "name": "Ada",
        "email": "ada@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    e1 = _customer_event(offset=1, op="c", after=base)
    e2 = _customer_event(
        offset=2,
        op="u",
        before=base,
        after={**base, "state": "DL"},
        ts_ms=1_700_000_100_000,
    )
    plan = plan_customer_scd2([e1, e2], existing_versions=[])
    assert len(plan.inserts) == 1
    assert plan.skipped_no_tracked_change == 1
    assert len(plan.closes) == 0


def test_replay_non_tracked_after_later_tracked_does_not_grow():
    """Force-replay must not treat historical non-tracked updates as new versions."""
    base = {
        "customer_id": 7,
        "name": "Ada",
        "email": "ada@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
        "state": "MH",
    }
    t0 = 1_700_000_000_000
    e1 = _customer_event(offset=1, op="c", after=base, ts_ms=t0)
    e2 = _customer_event(
        offset=2,
        op="u",
        before=base,
        after={**base, "state": "DL"},
        ts_ms=t0 + 50_000,
    )
    e3 = _customer_event(
        offset=3,
        op="u",
        before={**base, "state": "DL"},
        after={**base, "state": "DL", "city": "Mumbai"},
        ts_ms=t0 + 100_000,
    )
    first = plan_customer_scd2([e1, e2, e3], existing_versions=[])
    assert len(first.inserts) == 2
    assert first.skipped_no_tracked_change == 1

    v1, v2 = first.inserts
    existing = [
        CustomerVersion(
            customer_version_key=v1.customer_version_key,
            customer_id=v1.customer_id,
            name=v1.name,
            email=v1.email,
            city=v1.city,
            valid_from=v1.valid_from,
            valid_to=v2.valid_from,
            is_current=False,
            is_deleted=False,
            source_event_id=v1.source_event_id,
            source_lsn=v1.source_lsn,
            source_timestamp=v1.source_timestamp,
            processed_at=v1.processed_at,
        ),
        CustomerVersion(
            customer_version_key=v2.customer_version_key,
            customer_id=v2.customer_id,
            name=v2.name,
            email=v2.email,
            city=v2.city,
            valid_from=v2.valid_from,
            valid_to=None,
            is_current=True,
            is_deleted=False,
            source_event_id=v2.source_event_id,
            source_lsn=v2.source_lsn,
            source_timestamp=v2.source_timestamp,
            processed_at=v2.processed_at,
        ),
    ]
    replay = plan_customer_scd2([e1, e2, e3], existing_versions=existing)
    assert replay.inserts == []
    assert replay.closes == []
    assert not any(w["code"] == "scd2_timestamp_adjusted" for w in replay.warnings)


def test_delete_creates_deletion_marker():
    base = {
        "customer_id": 7,
        "name": "Ada",
        "email": "ada@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    e1 = _customer_event(offset=1, op="c", after=base)
    e2 = _customer_event(
        offset=2, op="d", before=base, after=None, ts_ms=1_700_000_200_000
    )
    plan = plan_customer_scd2([e1, e2], existing_versions=[])
    assert len(plan.inserts) == 2
    assert plan.inserts[1].is_deleted is True
    assert plan.inserts[1].is_current is True
    assert plan.inserts[1].name == "Ada"


def test_scd2_replay_skips_existing_event():
    base = {
        "customer_id": 7,
        "name": "Ada",
        "email": "ada@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    e1 = _customer_event(offset=1, op="c", after=base)
    key = customer_version_key(7, e1.event_id)
    existing = [
        CustomerVersion(
            customer_version_key=key,
            customer_id=7,
            name="Ada",
            email="ada@example.test",
            city="Pune",
            valid_from=datetime(2026, 1, 1, tzinfo=UTC),
            valid_to=None,
            is_current=True,
            is_deleted=False,
            source_event_id=e1.event_id,
            source_lsn="1",
            source_timestamp=datetime(2026, 1, 1, tzinfo=UTC),
            processed_at=datetime(2026, 1, 1, tzinfo=UTC),
        )
    ]
    plan = plan_customer_scd2([e1], existing_versions=existing)
    assert plan.skipped_existing == 1
    assert plan.inserts == []
    assert plan.closes == []


def test_timestamp_collision_adjusts():
    base = {
        "customer_id": 7,
        "name": "Ada",
        "email": "ada@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    ts = 1_700_000_000_000
    e1 = _customer_event(offset=1, op="c", after=base, ts_ms=ts)
    e2 = _customer_event(
        offset=2,
        op="u",
        before=base,
        after={**base, "city": "Mumbai"},
        ts_ms=ts,  # same millisecond
    )
    plan = plan_customer_scd2([e1, e2], existing_versions=[])
    assert len(plan.inserts) == 2
    assert plan.inserts[1].scd2_timestamp_adjusted is True
    assert plan.inserts[1].valid_from == plan.inserts[0].valid_from + timedelta(
        microseconds=1
    )
    assert any(w["code"] == "scd2_timestamp_adjusted" for w in plan.warnings)


def test_interval_invariant_one_current_in_plan():
    base = {
        "customer_id": 7,
        "name": "Ada",
        "email": "ada@example.test",
        "city": "Pune",
        "created_at": "2026-01-01T00:00:00Z",
    }
    events = [
        _customer_event(offset=1, op="c", after=base, ts_ms=1_700_000_000_000),
        _customer_event(
            offset=2,
            op="u",
            before=base,
            after={**base, "name": "A"},
            ts_ms=1_700_000_100_000,
        ),
        _customer_event(
            offset=3,
            op="u",
            before={**base, "name": "A"},
            after={**base, "name": "B"},
            ts_ms=1_700_000_200_000,
        ),
    ]
    plan = plan_customer_scd2(events, existing_versions=[])
    currents = [v for v in plan.inserts if v.is_current]
    # Only the last insert remains current in the plan; earlier ones are closed.
    assert len(currents) == 1
    assert currents[0].name == "B"
    assert len(plan.closes) == 2
