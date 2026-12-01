"""Unit tests for Bronze wrapper + path/manifest contracts."""

from __future__ import annotations

import gzip
import json

from ingestion.bronze_writer.batch import (
    PartitionBatch,
    build_manifest,
    manifest_key_for,
    object_key,
    sha256_hex,
)
from ingestion.bronze_writer.wrapper import build_wrapper, event_id_for, parse_topic_table


def test_event_id_stable():
    a = event_id_for("ecommerce.public.customers", 0, 42)
    b = event_id_for("ecommerce.public.customers", 0, 42)
    assert a == b
    assert len(a) == 64
    assert a != event_id_for("ecommerce.public.customers", 0, 43)


def test_tombstone_wrapper():
    wrapper = build_wrapper(
        topic="ecommerce.public.customers",
        partition=0,
        offset=9,
        key_bytes=b'{"customer_id":9}',
        value_bytes=None,
        kafka_timestamp="2026-11-30T09:00:00Z",
        ingested_at="2026-11-30T09:00:02Z",
        writer_version="1.0.0",
    )
    assert wrapper["payload"] is None
    assert wrapper["key"] == {"customer_id": 9}
    assert wrapper["ingestion"]["is_tombstone"] is True
    assert wrapper["ingestion"]["event_id"] == event_id_for(
        "ecommerce.public.customers", 0, 9
    )


def test_object_and_manifest_keys():
    data_key = object_key(
        prefix="bronze",
        source_system="postgres",
        schema="public",
        table="customers",
        ingest_date="2026-11-30",
        partition=0,
        first_offset=0,
        last_offset=499,
    )
    assert data_key == (
        "bronze/source=postgres/schema=public/table=customers/"
        "ingest_date=2026-11-30/topic_partition=0/batch_0_499.jsonl.gz"
    )
    assert manifest_key_for(data_key).endswith(".manifest.json")


def test_batch_gzip_roundtrip_and_manifest_checksum():
    batch = PartitionBatch(
        topic="ecommerce.public.customers",
        partition=0,
        max_records=10,
        max_bytes=1_000_000,
        max_age_seconds=60,
    )
    for offset in (0, 1):
        wrapper = build_wrapper(
            topic="ecommerce.public.customers",
            partition=0,
            offset=offset,
            key_bytes=b'{"customer_id":1}',
            value_bytes=b'{"op":"r","after":{"customer_id":1}}',
            kafka_timestamp="2026-11-30T09:00:00Z",
            ingested_at="2026-11-30T09:00:02Z",
            writer_version="1.0.0",
        )
        batch.add(offset, wrapper)
    data = batch.build_object_bytes()
    lines = gzip.decompress(data).decode("utf-8").splitlines()
    assert len(lines) == 2
    schema, table = parse_topic_table(batch.topic)
    manifest = build_manifest(
        topic=batch.topic,
        partition=0,
        first_offset=0,
        last_offset=1,
        record_count=2,
        data_object_key=object_key(
            prefix="bronze",
            source_system="postgres",
            schema=schema,
            table=table,
            ingest_date="2026-11-30",
            partition=0,
            first_offset=0,
            last_offset=1,
        ),
        data_bytes=data,
        min_ingested_at="2026-11-30T09:00:02Z",
        max_ingested_at="2026-11-30T09:00:02Z",
        writer_version="1.0.0",
        source_system="postgres",
        source_database="ecommerce",
        schema=schema,
        table=table,
        created_at="2026-11-30T09:00:09Z",
    )
    assert manifest["checksum_sha256"] == sha256_hex(data)
    assert manifest["batch_id"] == "ecommerce.public.customers-p0-o0-1-v1"
    assert json.loads(lines[0])["ingestion"]["offset"] == 0
