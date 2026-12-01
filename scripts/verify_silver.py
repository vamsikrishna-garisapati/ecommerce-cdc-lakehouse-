#!/usr/bin/env python3
"""Query Iceberg Silver/Gold tables and assert basic M3 invariants."""

from __future__ import annotations

import json
import os
import sys

from processing.config import ProcessingConfig
from processing.spark.session import build_spark_session
from processing.table_specs import SOURCE_TABLES


def main() -> int:
    # Ensure AWS SDK picks up MinIO credentials for Iceberg S3FileIO.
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
                df = spark.table(table)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"missing table {table}: {exc}")
                continue
            n = df.count()
            counts[spec.silver_table] = n
            key = spec.business_key
            dup = df.groupBy(key).count().filter("count > 1").count()
            if dup:
                errors.append(f"{table} has {dup} duplicate {key} values")
            null_keys = df.filter(df[key].isNull()).count()
            if null_keys:
                errors.append(f"{table} has {null_keys} null {key} values")

        for gold in ("fact_orders", "fact_payments"):
            table = f"{catalog}.gold.{gold}"
            try:
                df = spark.table(table)
            except Exception as exc:  # noqa: BLE001
                errors.append(f"missing table {table}: {exc}")
                continue
            n = df.count()
            counts[gold] = n
            pk = "order_id" if gold == "fact_orders" else "payment_id"
            dup = df.groupBy(pk).count().filter("count > 1").count()
            if dup:
                errors.append(f"{table} has {dup} duplicate {pk} values")

        # Orders fact should not exceed silver orders_current cardinality.
        if "orders_current" in counts and "fact_orders" in counts:
            if counts["fact_orders"] != counts["orders_current"]:
                errors.append(
                    "fact_orders row_count "
                    f"{counts['fact_orders']} != orders_current {counts['orders_current']}"
                )
    finally:
        spark.stop()

    print(json.dumps({"counts": counts, "errors": errors}, indent=2))
    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1
    if not counts:
        print("ERROR: no Silver/Gold tables found", file=sys.stderr)
        return 1
    print("silver_gold_verification_ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
