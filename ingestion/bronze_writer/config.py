"""Configuration for the Bronze writer (env / .env)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_TOPICS = (
    "ecommerce.public.customers",
    "ecommerce.public.sellers",
    "ecommerce.public.products",
    "ecommerce.public.orders",
    "ecommerce.public.order_items",
    "ecommerce.public.payments",
    "ecommerce.public.inventory",
)


def load_env() -> None:
    load_dotenv(REPO_ROOT / ".env")


def _bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _int(value: str | None, default: int) -> int:
    if value is None or value.strip() == "":
        return default
    return int(value)


@dataclass(frozen=True)
class BronzeWriterConfig:
    kafka_bootstrap_servers: str
    consumer_group: str
    topics: tuple[str, ...]
    auto_offset_reset: str
    enable_auto_commit: bool
    batch_max_records: int
    batch_max_bytes: int
    batch_max_age_seconds: float
    poll_timeout_seconds: float
    object_store_endpoint: str | None
    object_store_region: str
    object_store_access_key: str
    object_store_secret_key: str
    bronze_bucket: str
    bronze_prefix: str
    source_system: str
    source_database: str
    writer_version: str
    # Failure-injection: crash after durable object or after durable manifest.
    fi_crash_after: str | None
    max_runtime_seconds: float | None

    @classmethod
    def from_env(cls) -> BronzeWriterConfig:
        load_env()
        topics_raw = os.getenv("BRONZE_TOPICS", "").strip()
        topics = (
            tuple(t.strip() for t in topics_raw.split(",") if t.strip())
            if topics_raw
            else DEFAULT_TOPICS
        )
        prefix = os.getenv("BRONZE_PREFIX", "bronze").strip().strip("/")
        fi = os.getenv("BRONZE_FI_CRASH_AFTER", "").strip().lower() or None
        if fi not in {None, "object", "manifest"}:
            raise ValueError(
                "BRONZE_FI_CRASH_AFTER must be empty, 'object', or 'manifest'"
            )
        runtime = os.getenv("BRONZE_MAX_RUNTIME_SECONDS", "").strip()
        access = os.getenv(
            "OBJECT_STORE_ACCESS_KEY",
            os.getenv("MINIO_ROOT_USER", "local-minio-user"),
        )
        secret = os.getenv(
            "OBJECT_STORE_SECRET_KEY",
            os.getenv("MINIO_ROOT_PASSWORD", ""),
        )
        endpoint = os.getenv("OBJECT_STORE_ENDPOINT", "").strip() or None
        return cls(
            kafka_bootstrap_servers=os.getenv(
                "KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"
            ),
            consumer_group=os.getenv(
                "BRONZE_CONSUMER_GROUP",
                os.getenv("KAFKA_GROUP_ID", "ecommerce-bronze-writer-v1"),
            ),
            topics=topics,
            auto_offset_reset=os.getenv("BRONZE_AUTO_OFFSET_RESET", "earliest"),
            enable_auto_commit=_bool(os.getenv("BRONZE_AUTO_COMMIT"), False),
            batch_max_records=_int(os.getenv("BRONZE_BATCH_MAX_RECORDS"), 5000),
            batch_max_bytes=_int(os.getenv("BRONZE_BATCH_MAX_BYTES"), 33_554_432),
            batch_max_age_seconds=float(
                os.getenv("BRONZE_BATCH_MAX_AGE_SECONDS", "60")
            ),
            poll_timeout_seconds=float(os.getenv("BRONZE_POLL_TIMEOUT_SECONDS", "1.0")),
            object_store_endpoint=endpoint,
            object_store_region=os.getenv("OBJECT_STORE_REGION", "us-east-1"),
            object_store_access_key=access,
            object_store_secret_key=secret,
            bronze_bucket=os.getenv(
                "OBJECT_STORE_BUCKET",
                os.getenv("BRONZE_BUCKET", "ecommerce-lakehouse"),
            ),
            bronze_prefix=prefix,
            source_system=os.getenv("BRONZE_SOURCE_SYSTEM", "postgres"),
            source_database=os.getenv("SOURCE_DB_NAME", "ecommerce"),
            writer_version=os.getenv("BRONZE_WRITER_VERSION", "1.0.0"),
            fi_crash_after=fi,
            max_runtime_seconds=float(runtime) if runtime else None,
        )
