#!/usr/bin/env python3
"""Documented FI-BRZ drills for offset-after-manifest semantics (no Kafka required).

Covers:
  FI-BRZ-003  crash after object, before manifest → offsets uncommitted; orphan object
  FI-BRZ-004  crash after manifest, before offset → manifest durable; commit skipped
"""

from __future__ import annotations

import sys
from dataclasses import replace

from ingestion.bronze_writer.config import BronzeWriterConfig
from ingestion.bronze_writer.object_store import InMemoryObjectStore
from ingestion.bronze_writer.writer import BronzeLandingWriter, CrashAfterDurable


def _base_config(**overrides: object) -> BronzeWriterConfig:
    cfg = BronzeWriterConfig(
        kafka_bootstrap_servers="127.0.0.1:9092",
        consumer_group="fi-bronze",
        topics=("ecommerce.public.customers",),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        batch_max_records=2,
        batch_max_bytes=1_000_000,
        batch_max_age_seconds=60,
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
    return replace(cfg, **overrides)  # type: ignore[arg-type]


def _feed(writer: BronzeLandingWriter, n: int = 2) -> None:
    for offset in range(n):
        writer.ingest_message(
            topic="ecommerce.public.customers",
            partition=0,
            offset=offset,
            key_bytes=b'{"customer_id":1}',
            value_bytes=b'{"op":"c","after":{"customer_id":1}}',
            timestamp_type=1,
            timestamp_ms=1_700_000_000_000,
        )


def fi_brz_003() -> None:
    store = InMemoryObjectStore()
    commits: list[tuple[str, int, int]] = []
    writer = BronzeLandingWriter(
        _base_config(fi_crash_after="object", batch_max_records=2),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    try:
        _feed(writer)
        raise AssertionError("expected CrashAfterDurable after object")
    except CrashAfterDurable:
        pass
    gz = [k for k in store.objects if k.endswith(".jsonl.gz")]
    mans = [k for k in store.objects if k.endswith(".manifest.json")]
    assert gz, "expected orphan data object"
    assert not mans, "manifest must not exist after crash-after-object"
    assert commits == [], "offsets must remain uncommitted"
    print("FI-BRZ-003 PASS: orphan object, no manifest, no offset commit")


def fi_brz_004() -> None:
    store = InMemoryObjectStore()
    commits: list[tuple[str, int, int]] = []
    writer = BronzeLandingWriter(
        _base_config(fi_crash_after="manifest", batch_max_records=2),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    try:
        _feed(writer)
        raise AssertionError("expected CrashAfterDurable after manifest")
    except CrashAfterDurable:
        pass
    gz = [k for k in store.objects if k.endswith(".jsonl.gz")]
    mans = [k for k in store.objects if k.endswith(".manifest.json")]
    assert gz and mans, "object and manifest must be durable"
    assert commits == [], "offsets must remain uncommitted after crash-before-offset"
    print("FI-BRZ-004 PASS: object+manifest durable, offsets uncommitted (replay OK)")


def happy_path_commits() -> None:
    store = InMemoryObjectStore()
    commits: list[tuple[str, int, int]] = []
    writer = BronzeLandingWriter(
        _base_config(batch_max_records=2),
        store,
        commit_offsets=lambda t, p, o: commits.append((t, p, o)),
    )
    _feed(writer)
    assert commits == [("ecommerce.public.customers", 0, 2)]
    assert any(k.endswith(".manifest.json") for k in store.objects)
    print("HAPPY-PATH PASS: manifest then offset commit next_offset=2")


def main() -> int:
    happy_path_commits()
    fi_brz_003()
    fi_brz_004()
    print("fi_bronze_offset_protocol_ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
