#!/usr/bin/env python3
"""Assert Bronze manifests exist and checksums match stored objects."""

from __future__ import annotations

import gzip
import hashlib
import json
import sys

from ingestion.bronze_writer.config import DEFAULT_TOPICS, BronzeWriterConfig
from ingestion.bronze_writer.object_store import S3ObjectStore
from ingestion.bronze_writer.wrapper import parse_topic_table


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def main() -> int:
    cfg = BronzeWriterConfig.from_env()
    store = S3ObjectStore.from_settings(
        endpoint_url=cfg.object_store_endpoint,
        region=cfg.object_store_region,
        access_key=cfg.object_store_access_key,
        secret_key=cfg.object_store_secret_key,
        bucket=cfg.bronze_bucket,
    )
    prefix = f"{cfg.bronze_prefix.strip('/')}/"
    keys = store.list_keys(prefix)
    manifests = [k for k in keys if k.endswith(".manifest.json")]
    if not manifests:
        print(f"ERROR: no manifests under s3://{cfg.bronze_bucket}/{prefix}", file=sys.stderr)
        return 1

    tables_seen: set[str] = set()
    errors: list[str] = []
    for man_key in sorted(manifests):
        body = store.get_bytes(man_key)
        manifest = json.loads(body.decode("utf-8"))
        data_key = manifest["data_object_key"]
        if not store.exists(data_key):
            errors.append(f"missing data object for {man_key}: {data_key}")
            continue
        data = store.get_bytes(data_key)
        if len(data) != manifest["data_size_bytes"]:
            errors.append(
                f"size mismatch {data_key}: "
                f"stored={len(data)} manifest={manifest['data_size_bytes']}"
            )
        digest = sha256_hex(data)
        if digest != manifest["checksum_sha256"]:
            errors.append(
                f"checksum mismatch {data_key}: "
                f"stored={digest} manifest={manifest['checksum_sha256']}"
            )
        # Smoke-read first JSONL line.
        try:
            first = gzip.decompress(data).splitlines()[0]
            json.loads(first)
        except Exception as exc:  # noqa: BLE001
            errors.append(f"jsonl decode failed for {data_key}: {exc}")
        tables_seen.add(manifest["source"]["table"])

    expected_tables = {parse_topic_table(t)[1] for t in DEFAULT_TOPICS}
    missing_tables = sorted(expected_tables - tables_seen)

    print(f"manifests={len(manifests)} tables_with_manifests={sorted(tables_seen)}")
    if missing_tables:
        print(
            f"WARNING: no manifests yet for tables: {', '.join(missing_tables)}",
            file=sys.stderr,
        )
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    if missing_tables:
        # Soft-fail only when nothing validated; otherwise require all 7 for M2 verify.
        return 1
    print("bronze_manifest_verification_ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
