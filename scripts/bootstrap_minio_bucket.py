#!/usr/bin/env python3
"""Ensure the Bronze bucket exists on MinIO (host-side bootstrap)."""

from __future__ import annotations

import sys

from ingestion.bronze_writer.config import BronzeWriterConfig
from ingestion.bronze_writer.object_store import S3ObjectStore


def main() -> int:
    cfg = BronzeWriterConfig.from_env()
    if not cfg.object_store_secret_key:
        print("ERROR: MINIO_ROOT_PASSWORD / OBJECT_STORE_SECRET_KEY required", file=sys.stderr)
        return 1
    store = S3ObjectStore.from_settings(
        endpoint_url=cfg.object_store_endpoint,
        region=cfg.object_store_region,
        access_key=cfg.object_store_access_key,
        secret_key=cfg.object_store_secret_key,
        bucket=cfg.bronze_bucket,
    )
    store.ensure_bucket()
    print(f"bucket_ready bucket={cfg.bronze_bucket} endpoint={cfg.object_store_endpoint}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
