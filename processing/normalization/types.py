"""Type helpers for Debezium → Spark/Iceberg values."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any


def parse_decimal(value: Any, *, precision: int, scale: int) -> Decimal | None:
    if value is None:
        return None
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"invalid decimal value {value!r}") from exc
    # Quantize to declared scale without float coercion.
    quant = Decimal(1).scaleb(-scale)
    return dec.quantize(quant)


def parse_bool(value: Any) -> bool | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"true", "t", "1", "yes"}:
        return True
    if text in {"false", "f", "0", "no"}:
        return False
    raise ValueError(f"invalid boolean value {value!r}")


def parse_long(value: Any) -> int | None:
    if value is None:
        return None
    return int(value)


def parse_int(value: Any) -> int | None:
    if value is None:
        return None
    return int(value)


def parse_timestamp_utc(value: Any) -> datetime | None:
    """Normalize ISO-8601 or epoch-millis values to timezone-aware UTC datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)
    if isinstance(value, (int, float)):
        # Debezium ts_ms style epoch milliseconds.
        return datetime.fromtimestamp(float(value) / 1000.0, tz=UTC)
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def timestamp_to_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def business_date_utc(value: datetime | None) -> date | None:
    if value is None:
        return None
    return value.astimezone(UTC).date()
