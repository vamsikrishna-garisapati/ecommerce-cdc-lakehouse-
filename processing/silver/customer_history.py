"""Customer SCD Type 2 history: plan versions in Python, MERGE into Iceberg."""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from processing.normalization.debezium import CanonicalEvent
from processing.normalization.types import parse_timestamp_utc
from processing.silver.current_state import ensure_namespace, fq_table
from processing.silver.staging import _parse_image_field
from processing.table_specs import SOURCE_TABLES

logger = logging.getLogger(__name__)

TRACKED_ATTRIBUTES: tuple[str, ...] = ("name", "email", "city")
CUSTOMER_HISTORY_TABLE = "customer_history"


@dataclass
class CustomerVersion:
    customer_version_key: str
    customer_id: int
    name: str | None
    email: str | None
    city: str | None
    valid_from: datetime
    valid_to: datetime | None
    is_current: bool
    is_deleted: bool
    source_event_id: str
    source_lsn: str | None
    source_timestamp: datetime | None
    processed_at: datetime
    scd2_timestamp_adjusted: bool = False


@dataclass
class Scd2Plan:
    inserts: list[CustomerVersion] = field(default_factory=list)
    closes: list[tuple[str, datetime]] = field(default_factory=list)
    """(customer_version_key, valid_to) for versions that must be closed."""
    warnings: list[dict[str, Any]] = field(default_factory=list)
    skipped_existing: int = 0
    skipped_no_tracked_change: int = 0

    def record_close(self, version_key: str, valid_to: datetime) -> None:
        self.closes.append((version_key, valid_to))
        for ver in self.inserts:
            if ver.customer_version_key == version_key:
                ver.is_current = False
                ver.valid_to = valid_to
                break


def customer_version_key(customer_id: int, source_event_id: str) -> str:
    """Deterministic SHA-256 of customer_id|source_event_id."""
    payload = f"{customer_id}|{source_event_id}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _null_safe_eq(left: Any, right: Any) -> bool:
    return left == right


def _tracked_from_image(image: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(image, dict):
        return {"name": None, "email": None, "city": None}
    spec = SOURCE_TABLES["customers"]
    return {
        attr: _parse_image_field(spec, attr, image.get(attr))
        for attr in TRACKED_ATTRIBUTES
    }


def _event_timestamp(event: CanonicalEvent) -> datetime | None:
    return parse_timestamp_utc(event.source_event_timestamp)


def _ensure_increasing(
    proposed: datetime,
    previous_valid_from: datetime,
) -> tuple[datetime, bool]:
    if proposed > previous_valid_from:
        return proposed, False
    adjusted = previous_valid_from + timedelta(microseconds=1)
    return adjusted, True


def plan_customer_scd2(
    events: list[CanonicalEvent],
    *,
    existing_versions: list[CustomerVersion],
    processed_at: datetime | None = None,
) -> Scd2Plan:
    """Build inserts/closes from the full ordered customer event sequence.

    `existing_versions` should include all known history rows for affected
    customers (at least current rows + any source_event_id already applied).
    """
    processed = processed_at or datetime.now(tz=UTC)
    plan = Scd2Plan()

    by_customer: dict[int, list[CustomerVersion]] = {}
    for ver in existing_versions:
        by_customer.setdefault(ver.customer_id, []).append(ver)

    events_by_customer: dict[int, list[CanonicalEvent]] = {}
    for event in events:
        if event.source_table != "customers" or event.op == "tombstone":
            continue
        if event.business_key_value is None:
            continue
        events_by_customer.setdefault(event.business_key_value, []).append(event)

    for customer_id, cust_events in sorted(events_by_customer.items()):
        known = list(by_customer.get(customer_id, []))
        known_event_ids = {v.source_event_id for v in known}
        current = next((v for v in known if v.is_current), None)
        # Prefer the chronologically latest current if data is dirty; take first.
        if current is None and known:
            # Repair path: no current flag — treat latest valid_from as current.
            current = max(known, key=lambda v: v.valid_from)

        ordered = sorted(
            cust_events,
            key=lambda e: (e.topic, e.partition, e.offset),
        )
        for event in ordered:
            if event.event_id in known_event_ids:
                plan.skipped_existing += 1
                continue

            if event.op == "d":
                attrs = _tracked_from_image(event.before or event.after)
                event_ts = _event_timestamp(event) or processed
                adjusted = False
                if current is not None:
                    event_ts, adjusted = _ensure_increasing(event_ts, current.valid_from)
                    if current.is_current and not current.is_deleted:
                        plan.record_close(current.customer_version_key, event_ts)
                    elif current.is_current and current.is_deleted:
                        # Already deleted — still record no-op style skip.
                        plan.skipped_no_tracked_change += 1
                        continue
                def _attr(name: str) -> Any:
                    if attrs.get(name) is not None:
                        return attrs[name]
                    if current is not None:
                        return getattr(current, name)
                    return None

                key = customer_version_key(customer_id, event.event_id)
                new_ver = CustomerVersion(
                    customer_version_key=key,
                    customer_id=customer_id,
                    name=_attr("name"),
                    email=_attr("email"),
                    city=_attr("city"),
                    valid_from=event_ts,
                    valid_to=None,
                    is_current=True,
                    is_deleted=True,
                    source_event_id=event.event_id,
                    source_lsn=event.source_lsn,
                    source_timestamp=_event_timestamp(event),
                    processed_at=processed,
                    scd2_timestamp_adjusted=adjusted,
                )
                if adjusted:
                    plan.warnings.append(
                        {
                            "code": "scd2_timestamp_adjusted",
                            "customer_id": customer_id,
                            "source_event_id": event.event_id,
                        }
                    )
                plan.inserts.append(new_ver)
                known_event_ids.add(event.event_id)
                current = new_ver
                continue

            # Snapshot / create / update
            if not isinstance(event.after, dict):
                continue
            attrs = _tracked_from_image(event.after)
            event_ts = _event_timestamp(event) or processed

            if current is None:
                # Baseline: prefer created_at for snapshot when present.
                valid_from = event_ts
                if event.op == "r":
                    created = parse_timestamp_utc(event.after.get("created_at"))
                    if created is not None:
                        valid_from = created
                key = customer_version_key(customer_id, event.event_id)
                new_ver = CustomerVersion(
                    customer_version_key=key,
                    customer_id=customer_id,
                    name=attrs["name"],
                    email=attrs["email"],
                    city=attrs["city"],
                    valid_from=valid_from,
                    valid_to=None,
                    is_current=True,
                    is_deleted=False,
                    source_event_id=event.event_id,
                    source_lsn=event.source_lsn,
                    source_timestamp=_event_timestamp(event),
                    processed_at=processed,
                )
                plan.inserts.append(new_ver)
                known_event_ids.add(event.event_id)
                current = new_ver
                continue

            if current.is_deleted:
                # Resurrect via create/update after delete.
                event_ts, adjusted = _ensure_increasing(event_ts, current.valid_from)
                plan.record_close(current.customer_version_key, event_ts)
                key = customer_version_key(customer_id, event.event_id)
                new_ver = CustomerVersion(
                    customer_version_key=key,
                    customer_id=customer_id,
                    name=attrs["name"],
                    email=attrs["email"],
                    city=attrs["city"],
                    valid_from=event_ts,
                    valid_to=None,
                    is_current=True,
                    is_deleted=False,
                    source_event_id=event.event_id,
                    source_lsn=event.source_lsn,
                    source_timestamp=_event_timestamp(event),
                    processed_at=processed,
                    scd2_timestamp_adjusted=adjusted,
                )
                if adjusted:
                    plan.warnings.append(
                        {
                            "code": "scd2_timestamp_adjusted",
                            "customer_id": customer_id,
                            "source_event_id": event.event_id,
                        }
                    )
                plan.inserts.append(new_ver)
                known_event_ids.add(event.event_id)
                current = new_ver
                continue

            tracked_changed = not all(
                _null_safe_eq(attrs[a], getattr(current, a)) for a in TRACKED_ATTRIBUTES
            )
            if not tracked_changed:
                plan.skipped_no_tracked_change += 1
                continue

            event_ts, adjusted = _ensure_increasing(event_ts, current.valid_from)
            plan.record_close(current.customer_version_key, event_ts)
            key = customer_version_key(customer_id, event.event_id)
            new_ver = CustomerVersion(
                customer_version_key=key,
                customer_id=customer_id,
                name=attrs["name"],
                email=attrs["email"],
                city=attrs["city"],
                valid_from=event_ts,
                valid_to=None,
                is_current=True,
                is_deleted=False,
                source_event_id=event.event_id,
                source_lsn=event.source_lsn,
                source_timestamp=_event_timestamp(event),
                processed_at=processed,
                scd2_timestamp_adjusted=adjusted,
            )
            if adjusted:
                plan.warnings.append(
                    {
                        "code": "scd2_timestamp_adjusted",
                        "customer_id": customer_id,
                        "source_event_id": event.event_id,
                    }
                )
            plan.inserts.append(new_ver)
            known_event_ids.add(event.event_id)
            current = new_ver

    return plan


def ensure_customer_history_table(spark: SparkSession, catalog: str) -> str:
    ensure_namespace(spark, catalog, "silver")
    table = fq_table(catalog, "silver", CUSTOMER_HISTORY_TABLE)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            customer_version_key string,
            customer_id bigint,
            name string,
            email string,
            city string,
            valid_from timestamp,
            valid_to timestamp,
            is_current boolean,
            is_deleted boolean,
            source_event_id string,
            source_lsn string,
            source_timestamp timestamp,
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )
    logger.info("ensured_customer_history table=%s", table)
    return table


def load_existing_customer_versions(
    spark: SparkSession,
    catalog: str,
    customer_ids: list[int],
) -> list[CustomerVersion]:
    if not customer_ids:
        return []
    table = fq_table(catalog, "silver", CUSTOMER_HISTORY_TABLE)
    ids = ",".join(str(int(i)) for i in sorted(set(customer_ids)))
    rows = spark.sql(
        f"""
        SELECT customer_version_key, customer_id, name, email, city,
               valid_from, valid_to, is_current, is_deleted,
               source_event_id, source_lsn, source_timestamp, processed_at
        FROM {table}
        WHERE customer_id IN ({ids})
        """
    ).collect()
    out: list[CustomerVersion] = []
    for row in rows:
        out.append(
            CustomerVersion(
                customer_version_key=row["customer_version_key"],
                customer_id=int(row["customer_id"]),
                name=row["name"],
                email=row["email"],
                city=row["city"],
                valid_from=row["valid_from"].replace(tzinfo=UTC)
                if row["valid_from"].tzinfo is None
                else row["valid_from"].astimezone(UTC),
                valid_to=(
                    None
                    if row["valid_to"] is None
                    else (
                        row["valid_to"].replace(tzinfo=UTC)
                        if row["valid_to"].tzinfo is None
                        else row["valid_to"].astimezone(UTC)
                    )
                ),
                is_current=bool(row["is_current"]),
                is_deleted=bool(row["is_deleted"]),
                source_event_id=row["source_event_id"],
                source_lsn=row["source_lsn"],
                source_timestamp=(
                    None
                    if row["source_timestamp"] is None
                    else (
                        row["source_timestamp"].replace(tzinfo=UTC)
                        if row["source_timestamp"].tzinfo is None
                        else row["source_timestamp"].astimezone(UTC)
                    )
                ),
                processed_at=row["processed_at"].replace(tzinfo=UTC)
                if row["processed_at"].tzinfo is None
                else row["processed_at"].astimezone(UTC),
            )
        )
    return out


_HISTORY_SCHEMA = T.StructType(
    [
        T.StructField("customer_version_key", T.StringType(), False),
        T.StructField("customer_id", T.LongType(), False),
        T.StructField("name", T.StringType(), True),
        T.StructField("email", T.StringType(), True),
        T.StructField("city", T.StringType(), True),
        T.StructField("valid_from", T.TimestampType(), False),
        T.StructField("valid_to", T.TimestampType(), True),
        T.StructField("is_current", T.BooleanType(), False),
        T.StructField("is_deleted", T.BooleanType(), False),
        T.StructField("source_event_id", T.StringType(), False),
        T.StructField("source_lsn", T.StringType(), True),
        T.StructField("source_timestamp", T.TimestampType(), True),
        T.StructField("processed_at", T.TimestampType(), False),
    ]
)


def apply_customer_scd2(
    spark: SparkSession,
    catalog: str,
    events: list[CanonicalEvent],
    *,
    processed_at: datetime | None = None,
) -> dict[str, Any]:
    """Load existing history, plan SCD2 changes, MERGE inserts and closes."""
    ensure_customer_history_table(spark, catalog)
    customer_ids = sorted(
        {
            e.business_key_value
            for e in events
            if e.source_table == "customers"
            and e.business_key_value is not None
            and e.op != "tombstone"
        }
    )
    existing = load_existing_customer_versions(spark, catalog, customer_ids)
    plan = plan_customer_scd2(
        events, existing_versions=existing, processed_at=processed_at
    )
    target = fq_table(catalog, "silver", CUSTOMER_HISTORY_TABLE)

    if plan.closes:
        close_rows = [
            {"customer_version_key": key, "valid_to": valid_to}
            for key, valid_to in plan.closes
        ]
        close_schema = T.StructType(
            [
                T.StructField("customer_version_key", T.StringType(), False),
                T.StructField("valid_to", T.TimestampType(), False),
            ]
        )
        spark.createDataFrame(close_rows, schema=close_schema).createOrReplaceTempView(
            "stg_scd2_closes"
        )
        spark.sql(
            f"""
            MERGE INTO {target} AS t
            USING stg_scd2_closes AS s
            ON t.customer_version_key = s.customer_version_key
            WHEN MATCHED AND t.is_current = true THEN UPDATE SET
              t.valid_to = s.valid_to,
              t.is_current = false
            """
        )

    if plan.inserts:
        insert_rows = [
            {
                "customer_version_key": v.customer_version_key,
                "customer_id": v.customer_id,
                "name": v.name,
                "email": v.email,
                "city": v.city,
                "valid_from": v.valid_from,
                "valid_to": v.valid_to,
                "is_current": v.is_current,
                "is_deleted": v.is_deleted,
                "source_event_id": v.source_event_id,
                "source_lsn": v.source_lsn,
                "source_timestamp": v.source_timestamp,
                "processed_at": v.processed_at,
            }
            for v in plan.inserts
        ]
        spark.createDataFrame(insert_rows, schema=_HISTORY_SCHEMA).createOrReplaceTempView(
            "stg_scd2_inserts"
        )
        spark.sql(
            f"""
            MERGE INTO {target} AS t
            USING stg_scd2_inserts AS s
            ON t.customer_version_key = s.customer_version_key
            WHEN MATCHED THEN UPDATE SET
              t.name = s.name,
              t.email = s.email,
              t.city = s.city,
              t.valid_from = s.valid_from,
              t.valid_to = s.valid_to,
              t.is_current = s.is_current,
              t.is_deleted = s.is_deleted,
              t.source_lsn = s.source_lsn,
              t.source_timestamp = s.source_timestamp,
              t.processed_at = s.processed_at
            WHEN NOT MATCHED THEN INSERT (
              customer_version_key, customer_id, name, email, city,
              valid_from, valid_to, is_current, is_deleted,
              source_event_id, source_lsn, source_timestamp, processed_at
            ) VALUES (
              s.customer_version_key, s.customer_id, s.name, s.email, s.city,
              s.valid_from, s.valid_to, s.is_current, s.is_deleted,
              s.source_event_id, s.source_lsn, s.source_timestamp, s.processed_at
            )
            """
        )

    count = spark.table(target).count()
    summary = {
        "inserts": len(plan.inserts),
        "closes": len(plan.closes),
        "skipped_existing": plan.skipped_existing,
        "skipped_no_tracked_change": plan.skipped_no_tracked_change,
        "warnings": plan.warnings,
        "row_count": count,
    }
    logger.info("applied_customer_scd2 %s", summary)
    return summary
