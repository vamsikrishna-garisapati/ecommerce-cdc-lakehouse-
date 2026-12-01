#!/usr/bin/env python3
"""Verify M4 reliability artifacts: SCD2, inventory movements, DQ gates."""

from __future__ import annotations

import json
import os
import sys

from processing.config import ProcessingConfig
from processing.quality.checks import run_quality_suite
from processing.spark.session import build_spark_session
from processing.table_specs import SOURCE_TABLES


def main() -> int:
    cfg = ProcessingConfig.from_env()
    os.environ.setdefault("AWS_ACCESS_KEY_ID", cfg.object_store_access_key)
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", cfg.object_store_secret_key)
    os.environ.setdefault("AWS_REGION", cfg.object_store_region)

    spark = build_spark_session(cfg)
    catalog = cfg.iceberg_catalog_name
    errors: list[str] = []
    counts: dict[str, int] = {}

    try:
        for spec in SOURCE_TABLES.values():
            table = f"{catalog}.silver.{spec.silver_table}"
            try:
                counts[spec.silver_table] = spark.table(table).count()
            except Exception as exc:  # noqa: BLE001
                errors.append(f"missing {table}: {exc}")

        for name in (
            "customer_history",
            "fact_orders",
            "fact_payments",
            "fact_inventory_movements",
            "dim_customer",
            "dim_product",
            "daily_sales",
            "payment_performance",
        ):
            ns = "silver" if name == "customer_history" else "gold"
            table = f"{catalog}.{ns}.{name}"
            try:
                counts[name] = spark.table(table).count()
            except Exception as exc:  # noqa: BLE001
                errors.append(f"missing {table}: {exc}")

        if "customer_history" in counts and counts["customer_history"] == 0:
            errors.append("customer_history is empty")
        if (
            "fact_inventory_movements" in counts
            and counts["fact_inventory_movements"] == 0
            and counts.get("inventory_current", 0) > 0
        ):
            errors.append(
                "fact_inventory_movements empty while inventory_current has rows"
            )

        quality = run_quality_suite(spark, catalog)
        if not quality.passed:
            for fail in quality.critical_failures:
                errors.append(f"DQ {fail.check_id} {fail.name}: {fail.detail}")
    finally:
        spark.stop()

    payload = {"counts": counts, "errors": errors}
    print(json.dumps(payload, indent=2))
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    print("m4_verification_ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
