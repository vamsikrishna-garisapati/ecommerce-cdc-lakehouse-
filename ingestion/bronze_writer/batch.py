"""Per topic-partition batch buffering and serialization."""

from __future__ import annotations

import gzip
import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import Any


@dataclass
class BufferedRecord:
    offset: int
    wrapper: dict[str, Any]
    serialized_line: bytes


@dataclass
class PartitionBatch:
    topic: str
    partition: int
    max_records: int
    max_bytes: int
    max_age_seconds: float
    records: list[BufferedRecord] = field(default_factory=list)
    buffered_bytes: int = 0
    opened_monotonic: float = field(default_factory=time.monotonic)

    def add(self, offset: int, wrapper: dict[str, Any]) -> None:
        line = (json.dumps(wrapper, separators=(",", ":"), ensure_ascii=False) + "\n").encode(
            "utf-8"
        )
        self.records.append(
            BufferedRecord(offset=offset, wrapper=wrapper, serialized_line=line)
        )
        self.buffered_bytes += len(line)

    def should_flush(self, *, force: bool = False) -> bool:
        if not self.records:
            return False
        if force:
            return True
        if len(self.records) >= self.max_records:
            return True
        if self.buffered_bytes >= self.max_bytes:
            return True
        age = time.monotonic() - self.opened_monotonic
        return age >= self.max_age_seconds

    @property
    def first_offset(self) -> int:
        return self.records[0].offset

    @property
    def last_offset(self) -> int:
        return self.records[-1].offset

    def build_object_bytes(self) -> bytes:
        raw = b"".join(r.serialized_line for r in self.records)
        return gzip.compress(raw)

    def min_max_ingested_at(self) -> tuple[str, str]:
        stamps = [r.wrapper["ingestion"]["ingested_at"] for r in self.records]
        return min(stamps), max(stamps)


def batch_id(
    topic: str, partition: int, first_offset: int, last_offset: int, writer_version: str
) -> str:
    # Match illustrative contract: topic-pN-oFIRST-LAST-vMAJOR
    major = writer_version.split(".", 1)[0]
    return f"{topic}-p{partition}-o{first_offset}-{last_offset}-v{major}"


def object_key(
    *,
    prefix: str,
    source_system: str,
    schema: str,
    table: str,
    ingest_date: str,
    partition: int,
    first_offset: int,
    last_offset: int,
) -> str:
    base = prefix.strip("/")
    return (
        f"{base}/source={source_system}/schema={schema}/table={table}/"
        f"ingest_date={ingest_date}/topic_partition={partition}/"
        f"batch_{first_offset}_{last_offset}.jsonl.gz"
    )


def manifest_key_for(data_object_key: str) -> str:
    if not data_object_key.endswith(".jsonl.gz"):
        raise ValueError(f"unexpected data object key: {data_object_key}")
    return data_object_key[: -len(".jsonl.gz")] + ".manifest.json"


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_manifest(
    *,
    topic: str,
    partition: int,
    first_offset: int,
    last_offset: int,
    record_count: int,
    data_object_key: str,
    data_bytes: bytes,
    min_ingested_at: str,
    max_ingested_at: str,
    writer_version: str,
    source_system: str,
    source_database: str,
    schema: str,
    table: str,
    created_at: str,
) -> dict[str, Any]:
    return {
        "manifest_version": 1,
        "batch_id": batch_id(topic, partition, first_offset, last_offset, writer_version),
        "source": {
            "system": source_system,
            "database": source_database,
            "schema": schema,
            "table": table,
        },
        "topic": topic,
        "partition": partition,
        "first_offset": first_offset,
        "last_offset": last_offset,
        "record_count": record_count,
        "data_object_key": data_object_key,
        "data_size_bytes": len(data_bytes),
        "checksum_sha256": sha256_hex(data_bytes),
        "min_ingested_at": min_ingested_at,
        "max_ingested_at": max_ingested_at,
        "writer_version": writer_version,
        "created_at": created_at,
    }
