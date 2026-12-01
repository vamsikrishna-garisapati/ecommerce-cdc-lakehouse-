"""Deduplicate and order canonical CDC events."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from processing.normalization.debezium import CanonicalEvent


class ConflictingEventError(ValueError):
    """Raised when the same event_id appears with conflicting payload metadata."""


def _event_fingerprint(event: CanonicalEvent) -> tuple[Any, ...]:
    return (
        event.op,
        event.before_json,
        event.after_json,
        event.source_table,
        event.business_key_json,
        event.source_lsn,
        event.source_tx_id,
        event.topic,
        event.partition,
        event.offset,
        event.is_tombstone,
    )


def dedupe_by_event_id(
    events: Sequence[CanonicalEvent],
) -> tuple[list[CanonicalEvent], int]:
    """Keep the first occurrence of each event_id; fail on conflicting duplicates.

    Returns (deduped_events, duplicate_count_removed).
    """
    seen: dict[str, CanonicalEvent] = {}
    duplicates = 0
    for event in events:
        prior = seen.get(event.event_id)
        if prior is None:
            seen[event.event_id] = event
            continue
        duplicates += 1
        if _event_fingerprint(prior) != _event_fingerprint(event):
            raise ConflictingEventError(
                f"conflicting payloads for event_id={event.event_id}"
            )
    # Preserve first-seen order.
    ordered = list(seen.values())
    return ordered, duplicates


def order_events(events: Iterable[CanonicalEvent]) -> list[CanonicalEvent]:
    """Order by (source_table, topic, partition, offset)."""
    return sorted(
        events,
        key=lambda e: (e.source_table, e.topic, e.partition, e.offset),
    )


def latest_per_business_key(
    events: Sequence[CanonicalEvent],
    *,
    include_tombstones: bool = False,
) -> list[CanonicalEvent]:
    """Reduce to the latest apply-able event per (source_table, business_key).

    Expects events already deduped. Ordering uses partition+offset within a topic.
    Tombstones are skipped by default (transport-only).
    """
    latest: dict[tuple[str, str], CanonicalEvent] = {}
    for event in order_events(events):
        if event.op == "tombstone" and not include_tombstones:
            continue
        if event.business_key_value is None:
            continue
        key = (event.source_table, event.business_key_json)
        prior = latest.get(key)
        if prior is None:
            latest[key] = event
            continue
        # Same topic-partition assumed for a given entity key under stable partitioning.
        if (event.partition, event.offset) >= (prior.partition, prior.offset):
            latest[key] = event
    return order_events(latest.values())
