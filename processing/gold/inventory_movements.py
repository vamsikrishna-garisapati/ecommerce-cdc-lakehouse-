"""Derive gold.fact_inventory_movements from inventory CDC before/after images."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from processing.normalization.debezium import CanonicalEvent, QuarantineRecord
from processing.normalization.types import parse_int, parse_long, parse_timestamp_utc
from processing.silver.current_state import ensure_namespace, fq_table

logger = logging.getLogger(__name__)

MOVEMENT_TABLE = "fact_inventory_movements"
EVENT_TYPES = frozenset({"SNAPSHOT", "INSERT", "UPDATE", "DELETE"})


@dataclass
class MovementPlan:
    rows: list[dict[str, Any]] = field(default_factory=list)
    quarantined: list[QuarantineRecord] = field(default_factory=list)
    skipped_tombstones: int = 0


def _qty(image: dict[str, Any] | None, field_name: str) -> int | None:
    if not isinstance(image, dict):
        return None
    raw = image.get(field_name)
    if raw is None:
        return None
    return parse_int(raw)


def movement_row_from_event(
    event: CanonicalEvent,
    *,
    processed_at: datetime | None = None,
) -> dict[str, Any] | QuarantineRecord | None:
    """Map one inventory CDC event to a movement row, quarantine, or skip."""
    if event.source_table != "inventory":
        return None
    if event.op == "tombstone" or event.is_tombstone:
        return None
    if event.business_key_value is None:
        return QuarantineRecord(
            reason_code="inventory_missing_key",
            message="inventory movement requires business key",
            event_id=event.event_id,
            topic=event.topic,
            partition=event.partition,
            offset=event.offset,
            manifest_id=event.manifest_id,
            raw_wrapper={},
        )

    processed = processed_at or datetime.now(tz=UTC)
    event_ts = parse_timestamp_utc(event.source_event_timestamp) or processed
    inventory_id = event.business_key_value

    before = event.before
    after = event.after

    if event.op == "r":
        event_type = "SNAPSHOT"
        prev_on_hand = None
        new_on_hand = _qty(after, "quantity_on_hand")
        delta_on_hand = 0
        prev_reserved = None
        new_reserved = _qty(after, "quantity_reserved")
        delta_reserved = 0
        product_id = parse_long(after.get("product_id")) if after else None
        warehouse = str(after.get("warehouse_code")) if after and after.get("warehouse_code") else None
    elif event.op == "c":
        event_type = "INSERT"
        prev_on_hand = None
        new_on_hand = _qty(after, "quantity_on_hand")
        delta_on_hand = new_on_hand
        prev_reserved = None
        new_reserved = _qty(after, "quantity_reserved")
        delta_reserved = new_reserved
        product_id = parse_long(after.get("product_id")) if after else None
        warehouse = str(after.get("warehouse_code")) if after and after.get("warehouse_code") else None
    elif event.op == "u":
        if not isinstance(before, dict):
            return QuarantineRecord(
                reason_code="inventory_missing_before_image",
                message="inventory UPDATE requires before image for movement deltas",
                event_id=event.event_id,
                topic=event.topic,
                partition=event.partition,
                offset=event.offset,
                manifest_id=event.manifest_id,
                raw_wrapper={},
            )
        if not isinstance(after, dict):
            return QuarantineRecord(
                reason_code="inventory_missing_after_image",
                message="inventory UPDATE requires after image",
                event_id=event.event_id,
                topic=event.topic,
                partition=event.partition,
                offset=event.offset,
                manifest_id=event.manifest_id,
                raw_wrapper={},
            )
        event_type = "UPDATE"
        prev_on_hand = _qty(before, "quantity_on_hand")
        new_on_hand = _qty(after, "quantity_on_hand")
        prev_reserved = _qty(before, "quantity_reserved")
        new_reserved = _qty(after, "quantity_reserved")
        if prev_on_hand is None or new_on_hand is None:
            return QuarantineRecord(
                reason_code="inventory_incomplete_quantities",
                message="inventory UPDATE missing on_hand quantities",
                event_id=event.event_id,
                topic=event.topic,
                partition=event.partition,
                offset=event.offset,
                manifest_id=event.manifest_id,
                raw_wrapper={},
            )
        delta_on_hand = new_on_hand - prev_on_hand
        if prev_reserved is not None and new_reserved is not None:
            delta_reserved = new_reserved - prev_reserved
        else:
            delta_reserved = None
        product_id = parse_long(after.get("product_id"))
        warehouse = str(after.get("warehouse_code")) if after.get("warehouse_code") else None
    elif event.op == "d":
        event_type = "DELETE"
        image = before or after
        prev_on_hand = _qty(image, "quantity_on_hand")
        new_on_hand = None
        delta_on_hand = -prev_on_hand if prev_on_hand is not None else None
        prev_reserved = _qty(image, "quantity_reserved")
        new_reserved = None
        delta_reserved = -prev_reserved if prev_reserved is not None else None
        product_id = parse_long(image.get("product_id")) if isinstance(image, dict) else None
        warehouse = (
            str(image.get("warehouse_code"))
            if isinstance(image, dict) and image.get("warehouse_code")
            else None
        )
    else:
        return None

    return {
        "event_id": event.event_id,
        "inventory_id": inventory_id,
        "product_id": product_id,
        "warehouse_code": warehouse,
        "event_type": event_type,
        "event_timestamp": event_ts,
        "previous_quantity_on_hand": prev_on_hand,
        "new_quantity_on_hand": new_on_hand,
        "delta_quantity_on_hand": delta_on_hand,
        "previous_quantity_reserved": prev_reserved,
        "new_quantity_reserved": new_reserved,
        "delta_quantity_reserved": delta_reserved,
        "source_lsn": event.source_lsn,
        "topic": event.topic,
        "partition": event.partition,
        "offset": event.offset,
        "processed_at": processed,
    }


def plan_inventory_movements(
    events: list[CanonicalEvent],
    *,
    processed_at: datetime | None = None,
) -> MovementPlan:
    plan = MovementPlan()
    seen_event_ids: set[str] = set()
    for event in sorted(
        (e for e in events if e.source_table == "inventory"),
        key=lambda e: (e.topic, e.partition, e.offset),
    ):
        if event.op == "tombstone" or event.is_tombstone:
            plan.skipped_tombstones += 1
            continue
        if event.event_id in seen_event_ids:
            continue
        result = movement_row_from_event(event, processed_at=processed_at)
        if result is None:
            continue
        if isinstance(result, QuarantineRecord):
            plan.quarantined.append(result)
            continue
        seen_event_ids.add(event.event_id)
        plan.rows.append(result)
    return plan


_MOVEMENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), False),
        T.StructField("inventory_id", T.LongType(), False),
        T.StructField("product_id", T.LongType(), True),
        T.StructField("warehouse_code", T.StringType(), True),
        T.StructField("event_type", T.StringType(), False),
        T.StructField("event_timestamp", T.TimestampType(), False),
        T.StructField("previous_quantity_on_hand", T.IntegerType(), True),
        T.StructField("new_quantity_on_hand", T.IntegerType(), True),
        T.StructField("delta_quantity_on_hand", T.IntegerType(), True),
        T.StructField("previous_quantity_reserved", T.IntegerType(), True),
        T.StructField("new_quantity_reserved", T.IntegerType(), True),
        T.StructField("delta_quantity_reserved", T.IntegerType(), True),
        T.StructField("source_lsn", T.StringType(), True),
        T.StructField("topic", T.StringType(), False),
        T.StructField("partition", T.IntegerType(), False),
        T.StructField("offset", T.LongType(), False),
        T.StructField("processed_at", T.TimestampType(), False),
    ]
)


def ensure_inventory_movements_table(spark: SparkSession, catalog: str) -> str:
    ensure_namespace(spark, catalog, "gold")
    table = fq_table(catalog, "gold", MOVEMENT_TABLE)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            event_id string,
            inventory_id bigint,
            product_id bigint,
            warehouse_code string,
            event_type string,
            event_timestamp timestamp,
            previous_quantity_on_hand int,
            new_quantity_on_hand int,
            delta_quantity_on_hand int,
            previous_quantity_reserved int,
            new_quantity_reserved int,
            delta_quantity_reserved int,
            source_lsn string,
            topic string,
            partition int,
            offset bigint,
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )
    logger.info("ensured_fact_inventory_movements table=%s", table)
    return table


def apply_inventory_movements(
    spark: SparkSession,
    catalog: str,
    events: list[CanonicalEvent],
    *,
    processed_at: datetime | None = None,
) -> dict[str, Any]:
    """MERGE movement rows by event_id (idempotent under replay)."""
    ensure_inventory_movements_table(spark, catalog)
    plan = plan_inventory_movements(events, processed_at=processed_at)
    target = fq_table(catalog, "gold", MOVEMENT_TABLE)

    if plan.rows:
        spark.createDataFrame(plan.rows, schema=_MOVEMENT_SCHEMA).createOrReplaceTempView(
            "stg_inventory_movements"
        )
        spark.sql(
            f"""
            MERGE INTO {target} AS t
            USING stg_inventory_movements AS s
            ON t.event_id = s.event_id
            WHEN MATCHED THEN UPDATE SET
              t.inventory_id = s.inventory_id,
              t.product_id = s.product_id,
              t.warehouse_code = s.warehouse_code,
              t.event_type = s.event_type,
              t.event_timestamp = s.event_timestamp,
              t.previous_quantity_on_hand = s.previous_quantity_on_hand,
              t.new_quantity_on_hand = s.new_quantity_on_hand,
              t.delta_quantity_on_hand = s.delta_quantity_on_hand,
              t.previous_quantity_reserved = s.previous_quantity_reserved,
              t.new_quantity_reserved = s.new_quantity_reserved,
              t.delta_quantity_reserved = s.delta_quantity_reserved,
              t.source_lsn = s.source_lsn,
              t.topic = s.topic,
              t.partition = s.partition,
              t.offset = s.offset,
              t.processed_at = s.processed_at
            WHEN NOT MATCHED THEN INSERT (
              event_id, inventory_id, product_id, warehouse_code, event_type,
              event_timestamp, previous_quantity_on_hand, new_quantity_on_hand,
              delta_quantity_on_hand, previous_quantity_reserved,
              new_quantity_reserved, delta_quantity_reserved, source_lsn,
              topic, partition, offset, processed_at
            ) VALUES (
              s.event_id, s.inventory_id, s.product_id, s.warehouse_code,
              s.event_type, s.event_timestamp, s.previous_quantity_on_hand,
              s.new_quantity_on_hand, s.delta_quantity_on_hand,
              s.previous_quantity_reserved, s.new_quantity_reserved,
              s.delta_quantity_reserved, s.source_lsn, s.topic, s.partition,
              s.offset, s.processed_at
            )
            """
        )

    count = spark.table(target).count()
    summary = {
        "staged": len(plan.rows),
        "quarantined": len(plan.quarantined),
        "skipped_tombstones": plan.skipped_tombstones,
        "quarantine_reasons": [q.reason_code for q in plan.quarantined],
        "row_count": count,
    }
    logger.info("applied_inventory_movements %s", summary)
    return summary
