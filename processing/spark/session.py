"""Create a Spark 4.1 session with Iceberg HadoopCatalog and S3A/MinIO."""

from __future__ import annotations

import logging
import os
from pathlib import Path
from urllib.parse import urlparse

from processing.config import ProcessingConfig

logger = logging.getLogger(__name__)

# Pinned runtime jars (downloaded by scripts/ensure_spark_jars.sh).
REQUIRED_JAR_NAMES = (
    "iceberg-spark-runtime-4.1_2.13-1.11.0.jar",
    "hadoop-aws-3.4.1.jar",
    "bundle-2.29.51.jar",  # software.amazon.awssdk:bundle (Hadoop 3.4 S3A)
)


def resolve_jars(jar_dir: Path) -> list[str]:
    missing = [name for name in REQUIRED_JAR_NAMES if not (jar_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(
            f"Missing Spark jars in {jar_dir}: {', '.join(missing)}. "
            "Run: make ensure-spark-jars"
        )
    return [str(jar_dir / name) for name in REQUIRED_JAR_NAMES]


def _warehouse_for_hadoop(uri: str) -> str:
    # HadoopCatalog resolves the warehouse via Hadoop FileSystem → use s3a://.
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def _endpoint_host(endpoint: str) -> str:
    if not endpoint:
        return "127.0.0.1:9000"
    parsed = urlparse(endpoint if "://" in endpoint else f"http://{endpoint}")
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    return f"{host}:{port}"


def build_spark_session(cfg: ProcessingConfig):
    """Build SparkSession configured for Iceberg format v2 + MinIO S3A."""
    # Import lazily so unit tests need not install/load a JVM.
    from pyspark.sql import SparkSession

    os.environ.setdefault("AWS_ACCESS_KEY_ID", cfg.object_store_access_key)
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", cfg.object_store_secret_key)
    os.environ.setdefault("AWS_REGION", cfg.object_store_region)
    os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")
    # PySpark collect() materializes TIMESTAMP as naive datetimes in the JVM
    # default zone. Force UTC so SCD2 as-of comparisons match Bronze event times.
    os.environ["TZ"] = "UTC"
    try:
        import time as _time

        _time.tzset()
    except (AttributeError, OSError):
        pass

    jars = resolve_jars(cfg.jar_dir)
    warehouse = _warehouse_for_hadoop(cfg.iceberg_warehouse)
    catalog = cfg.iceberg_catalog_name
    endpoint = cfg.object_store_endpoint or "http://127.0.0.1:9000"
    endpoint_host = _endpoint_host(endpoint)
    ssl_enabled = endpoint.startswith("https://")
    java_tz = "-Duser.timezone=UTC"

    builder = (
        SparkSession.builder.appName(cfg.app_name)
        .master(cfg.spark_master)
        .config("spark.driver.memory", cfg.spark_driver_memory)
        .config("spark.sql.shuffle.partitions", str(cfg.spark_shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.extraJavaOptions", java_tz)
        .config("spark.executor.extraJavaOptions", java_tz)
        .config("spark.jars", ",".join(jars))
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog}.type", "hadoop")
        .config(f"spark.sql.catalog.{catalog}.warehouse", warehouse)
        # S3A (Hadoop FileIO) for MinIO — HadoopCatalog requires a Hadoop FS scheme.
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "true" if ssl_enabled else "false",
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", cfg.object_store_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", cfg.object_store_secret_key)
        .config("spark.hadoop.fs.s3a.endpoint", endpoint_host)
        .config("spark.hadoop.fs.s3a.region", cfg.object_store_region)
        # Avoid change-detection issues against MinIO.
        .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
        .config("spark.hadoop.fs.s3a.change.detection.version.required", "false")
        .config("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "false"))
        .config("spark.driver.host", os.getenv("SPARK_DRIVER_HOST", "127.0.0.1"))
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    logger.info(
        "spark_session_ready spark=%s iceberg_catalog=%s warehouse=%s",
        spark.version,
        catalog,
        warehouse,
    )
    return spark
