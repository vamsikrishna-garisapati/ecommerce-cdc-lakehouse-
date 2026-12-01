"""Build typed Silver staging rows from canonical events."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from processing.normalization.debezium import CanonicalEvent
from processing.normalization.types import (
    parse_bool,
    parse_decimal,
    parse_int,
    parse_long,
    parse_timestamp_utc,
)
from processing.table_specs import (
    APPLY_OPS,
    SOURCE_TABLES,
    SourceTableSpec,
    source_field_name,
)


def _parse_image_field(spec: SourceTableSpec, name: str, value: Any) -> Any:
    if value is None:
        return None
    if name in spec.long_columns:
        return parse_long(value)
    if name in spec.int_columns:
        return parse_int(value)
    if name in spec.bool_columns:
        return parse_bool(value)
    for col, precision, scale in spec.decimal_columns:
        if col == name:
            return parse_decimal(value, precision=precision, scale=scale)
    if name in spec.timestamp_columns:
        return parse_timestamp_utc(value)
    return value if value is None else str(value)


def staging_row_from_event(
    event: CanonicalEvent,
    *,
    processed_at: datetime | None = None,
) -> dict[str, Any] | None:
    """Project one canonical event into a Silver current-state staging row."""
    if event.op not in APPLY_OPS:
        return None
    if event.source_table not in SOURCE_TABLES:
        return None
    if event.business_key_value is None:
        return None

    spec = SOURCE_TABLES[event.source_table]
    processed = processed_at or datetime.now(tz=UTC)
    row: dict[str, Any] = {
        "op": event.op,
        "event_id": event.event_id,
        "source_lsn": event.source_lsn,
        "source_event_timestamp": parse_timestamp_utc(event.source_event_timestamp),
        "topic": event.topic,
        "partition": event.partition,
        "offset": event.offset,
        "processed_at": processed,
        "is_deleted": event.op == "d",
        spec.business_key: event.business_key_value,
    }

    image = event.after if event.op != "d" else (event.before or event.after)
    if event.op == "d":
        # Keep last-known business columns when before image exists.
        for col in spec.business_columns:
            if col == spec.business_key:
                continue
            src_field = source_field_name(event.source_table, col)
            raw = image.get(src_field) if isinstance(image, dict) else None
            row[col] = _parse_image_field(spec, col, raw) if image else None
    else:
        assert isinstance(event.after, dict)
        for col in spec.business_columns:
            if col == spec.business_key:
                continue
            src_field = source_field_name(event.source_table, col)
            row[col] = _parse_image_field(spec, col, event.after.get(src_field))

    return row


def decimal_to_str(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    return value
