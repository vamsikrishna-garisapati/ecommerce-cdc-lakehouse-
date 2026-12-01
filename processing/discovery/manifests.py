"""Discover and validate Bronze completion manifests."""

from __future__ import annotations

import gzip
import hashlib
import json
import logging
from dataclasses import dataclass
from typing import Any

from ingestion.bronze_writer.object_store import ObjectStore
from processing.table_specs import SOURCE_TABLES

logger = logging.getLogger(__name__)

SUPPORTED_MANIFEST_VERSIONS = frozenset({1})


@dataclass(frozen=True)
class ValidatedManifest:
    manifest_key: str
    manifest: dict[str, Any]
    data_object_key: str
    data_bytes: bytes

    @property
    def batch_id(self) -> str:
        return str(self.manifest["batch_id"])

    @property
    def source_table(self) -> str:
        return str(self.manifest["source"]["table"])


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def discover_and_validate_manifests(
    store: ObjectStore,
    *,
    bronze_prefix: str,
    max_manifests: int = 10_000,
    skip_batch_ids: set[str] | None = None,
) -> list[ValidatedManifest]:
    """List manifests under Bronze prefix, validate object/checksum, return ready set."""
    skip = skip_batch_ids or set()
    prefix = bronze_prefix.strip("/") + "/"
    keys = store.list_keys(prefix)
    manifest_keys = sorted(k for k in keys if k.endswith(".manifest.json"))
    validated: list[ValidatedManifest] = []

    for man_key in manifest_keys:
        if len(validated) >= max_manifests:
            break
        body = store.get_bytes(man_key)
        try:
            manifest = json.loads(body.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"manifest JSON parse failed for {man_key}: {exc}") from exc

        version = manifest.get("manifest_version")
        if version not in SUPPORTED_MANIFEST_VERSIONS:
            raise RuntimeError(
                f"unsupported manifest_version={version!r} for {man_key}"
            )

        batch_id = manifest.get("batch_id")
        if not batch_id or not isinstance(batch_id, str):
            raise RuntimeError(f"missing batch_id in {man_key}")
        if batch_id in skip:
            logger.info("skip_already_processed batch_id=%s", batch_id)
            continue

        source = manifest.get("source") or {}
        table = source.get("table")
        if table not in SOURCE_TABLES:
            raise RuntimeError(f"manifest {man_key} has unknown table {table!r}")

        data_key = manifest.get("data_object_key")
        if not data_key or not isinstance(data_key, str):
            raise RuntimeError(f"manifest {man_key} missing data_object_key")
        if not store.exists(data_key):
            raise RuntimeError(f"missing data object for {man_key}: {data_key}")

        data = store.get_bytes(data_key)
        expected_size = manifest.get("data_size_bytes")
        if expected_size is None or len(data) != int(expected_size):
            raise RuntimeError(
                f"size mismatch {data_key}: stored={len(data)} "
                f"manifest={expected_size}"
            )
        digest = sha256_hex(data)
        expected_digest = manifest.get("checksum_sha256")
        if digest != expected_digest:
            raise RuntimeError(
                f"checksum mismatch {data_key}: stored={digest} "
                f"manifest={expected_digest}"
            )

        record_count = manifest.get("record_count")
        if record_count is None or int(record_count) < 0:
            raise RuntimeError(f"invalid record_count in {man_key}")

        # Ensure gzip/JSONL is decodable.
        try:
            lines = gzip.decompress(data).splitlines()
            if lines:
                json.loads(lines[0])
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(f"jsonl decode failed for {data_key}: {exc}") from exc

        validated.append(
            ValidatedManifest(
                manifest_key=man_key,
                manifest=manifest,
                data_object_key=data_key,
                data_bytes=data,
            )
        )

    return validated


def read_bronze_wrappers(data_bytes: bytes) -> list[dict[str, Any]]:
    """Decode a Bronze JSONL/GZIP object into wrapper dicts."""
    raw = gzip.decompress(data_bytes)
    wrappers: list[dict[str, Any]] = []
    for line in raw.splitlines():
        if not line.strip():
            continue
        wrappers.append(json.loads(line))
    return wrappers
