"""Processing configuration (env / .env)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

from processing import PROCESSING_CONTRACT_VERSION

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_JAR_DIR = REPO_ROOT / ".cache" / "jars"


def load_env() -> None:
    load_dotenv(REPO_ROOT / ".env")


def _int(value: str | None, default: int) -> int:
    if value is None or value.strip() == "":
        return default
    return int(value)


def _bool(value: str | None, default: bool = False) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class ProcessingConfig:
    object_store_endpoint: str | None
    object_store_region: str
    object_store_access_key: str
    object_store_secret_key: str
    bronze_bucket: str
    bronze_prefix: str
    control_prefix: str
    iceberg_catalog_name: str
    iceberg_warehouse: str
    spark_master: str
    spark_driver_memory: str
    spark_shuffle_partitions: int
    processing_contract_version: str
    jar_dir: Path
    max_manifests: int
    force_replay: bool
    app_name: str

    @classmethod
    def from_env(cls, *, force_replay: bool | None = None) -> ProcessingConfig:
        load_env()
        access = os.getenv(
            "OBJECT_STORE_ACCESS_KEY",
            os.getenv("MINIO_ROOT_USER", "local-minio-user"),
        )
        secret = os.getenv(
            "OBJECT_STORE_SECRET_KEY",
            os.getenv("MINIO_ROOT_PASSWORD", ""),
        )
        endpoint = os.getenv("OBJECT_STORE_ENDPOINT", "").strip() or None
        jar_dir = Path(
            os.getenv("SPARK_JAR_DIR", str(DEFAULT_JAR_DIR))
        ).expanduser()
        replay = (
            force_replay
            if force_replay is not None
            else _bool(os.getenv("PROCESSING_FORCE_REPLAY"), False)
        )
        return cls(
            object_store_endpoint=endpoint,
            object_store_region=os.getenv("OBJECT_STORE_REGION", "us-east-1"),
            object_store_access_key=access,
            object_store_secret_key=secret,
            bronze_bucket=os.getenv(
                "OBJECT_STORE_BUCKET",
                os.getenv("BRONZE_BUCKET", "ecommerce-lakehouse"),
            ),
            bronze_prefix=os.getenv("BRONZE_PREFIX", "bronze").strip().strip("/"),
            control_prefix=os.getenv("CONTROL_PREFIX", "control").strip().strip("/"),
            iceberg_catalog_name=os.getenv("ICEBERG_CATALOG_NAME", "lakehouse"),
            iceberg_warehouse=os.getenv(
                "ICEBERG_WAREHOUSE", "s3a://ecommerce-lakehouse/warehouse"
            ),
            spark_master=os.getenv("SPARK_MASTER", "local[*]"),
            spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "2g"),
            spark_shuffle_partitions=_int(os.getenv("SPARK_SHUFFLE_PARTITIONS"), 4),
            processing_contract_version=os.getenv(
                "PROCESSING_CONTRACT_VERSION", PROCESSING_CONTRACT_VERSION
            ),
            jar_dir=jar_dir,
            max_manifests=_int(os.getenv("PROCESSING_MAX_MANIFESTS"), 10_000),
            force_replay=replay,
            app_name=os.getenv("SPARK_APP_NAME", "ecommerce-m4-process-bronze"),
        )
