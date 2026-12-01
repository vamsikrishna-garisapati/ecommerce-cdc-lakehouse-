"""Offset-after-manifest protocol and FI-BRZ crash semantics."""

from __future__ import annotations

from dataclasses import replace

import pytest

from ingestion.bronze_writer.config import BronzeWriterConfig
from ingestion.bronze_writer.object_store import InMemoryObjectStore
from ingestion.bronze_writer.writer import BronzeLandingWriter, CrashAfterDurable


def _cfg(**overrides: object) -> BronzeWriterConfig:
    base = BronzeWriterConfig(
        kafka_bootstrap_servers="127.0.0.1:9092",
        consumer_group="test-bronze",
        topics=("ecommerce.public.customers",),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        batch_max_records=2,
        batch_max_bytes=1_000_000,
        batch_max_age_seconds=3600,
        poll_timeout_seconds=1.0,
        object_store_endpoint="http://127.0.0.1:9000",
        object_store_region="us-east-1",
        object_store_access_key="x",
        object_store_secret_key="y",
        bronze_bucket="test",
        bronze_prefix="bronze",
        source_system="postgres",
        source_database="ecommerce",
        writer_version="1.0.0",
        fi_crash_after=None,
        max_runtime_seconds=None,
    )
    return replace(base, **overrides)  # type: ignore[arg-type]


def _feed(writer: BronzeLandingWriter, offsets: range | list[int]) -> None:
    for offset in offsets:
        writer.ingest_message(
            topic="ecommerce.public.customers",
            partition=0,
            offset=offset,
            key_bytes=b'{"customer_id":1}',
            value_bytes=b'{"op":"c","after":{"customer_id":1}}',
            timestamp_type=1,
            timestamp_ms=1_700_000_000_000,
        )


def test_commit_only_after_manifest():
    store = InMemoryObjectStore()
    commits: list[tuple[str, int, int]] = []
    writer = BronzeLandingWriter(
        _cfg(),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    _feed(writer, range(2))
    assert commits == [("ecommerce.public.customers", 0, 2)]
    assert any(k.endswith(".jsonl.gz") for k in store.objects)
    assert any(k.endswith(".manifest.json") for k in store.objects)


def test_fi_brz_003_crash_after_object_before_manifest():
    store = InMemoryObjectStore()
    commits: list[tuple[str, int, int]] = []
    writer = BronzeLandingWriter(
        _cfg(fi_crash_after="object"),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    with pytest.raises(CrashAfterDurable):
        _feed(writer, range(2))
    assert any(k.endswith(".jsonl.gz") for k in store.objects)
    assert not any(k.endswith(".manifest.json") for k in store.objects)
    assert commits == []


def test_fi_brz_004_crash_after_manifest_before_offset():
    store = InMemoryObjectStore()
    commits: list[tuple[str, int, int]] = []
    writer = BronzeLandingWriter(
        _cfg(fi_crash_after="manifest"),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    with pytest.raises(CrashAfterDurable):
        _feed(writer, range(2))
    assert any(k.endswith(".jsonl.gz") for k in store.objects)
    assert any(k.endswith(".manifest.json") for k in store.objects)
    assert commits == []


def test_immutable_conflict_fails_without_commit():
    store = InMemoryObjectStore()
    commits: list[tuple[str, int, int]] = []
    writer = BronzeLandingWriter(
        _cfg(),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    _feed(writer, range(2))
    assert commits
    commits.clear()
    # Second writer with different payload but same offsets → conflict.
    writer2 = BronzeLandingWriter(
        _cfg(),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    with pytest.raises(RuntimeError, match="immutable object conflict"):
        for offset in range(2):
            writer2.ingest_message(
                topic="ecommerce.public.customers",
                partition=0,
                offset=offset,
                key_bytes=b'{"customer_id":1}',
                value_bytes=b'{"op":"u","after":{"customer_id":1,"name":"other"}}',
                timestamp_type=1,
                timestamp_ms=1_700_000_000_000,
            )
    assert commits == []
