"""Post-seed foreign-key and count validation for the source database."""

from __future__ import annotations

from typing import Any

import psycopg


SOURCE_TABLES = (
    "customers",
    "sellers",
    "products",
    "orders",
    "order_items",
    "payments",
    "inventory",
)

FK_CHECKS: tuple[tuple[str, str, str, str], ...] = (
    ("products", "seller_id", "sellers", "seller_id"),
    ("orders", "customer_id", "customers", "customer_id"),
    ("order_items", "order_id", "orders", "order_id"),
    ("order_items", "product_id", "products", "product_id"),
    ("payments", "order_id", "orders", "order_id"),
    ("inventory", "product_id", "products", "product_id"),
)


def table_counts(conn: psycopg.Connection) -> dict[str, int]:
    counts: dict[str, int] = {}
    with conn.cursor() as cur:
        for table in SOURCE_TABLES:
            cur.execute(f"SELECT COUNT(*) FROM public.{table}")
            counts[table] = int(cur.fetchone()[0])
    return counts


def orphan_foreign_keys(conn: psycopg.Connection) -> list[dict[str, Any]]:
    orphans: list[dict[str, Any]] = []
    with conn.cursor() as cur:
        for child, child_col, parent, parent_col in FK_CHECKS:
            cur.execute(
                f"""
                SELECT COUNT(*)
                FROM public.{child} c
                LEFT JOIN public.{parent} p ON c.{child_col} = p.{parent_col}
                WHERE p.{parent_col} IS NULL
                """
            )
            count = int(cur.fetchone()[0])
            if count:
                orphans.append(
                    {
                        "child_table": child,
                        "child_column": child_col,
                        "parent_table": parent,
                        "parent_column": parent_col,
                        "orphan_count": count,
                    }
                )
    return orphans


def validate_seed(conn: psycopg.Connection) -> dict[str, Any]:
    counts = table_counts(conn)
    orphans = orphan_foreign_keys(conn)
    inventory_identity: str | None = None
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relreplident
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public' AND c.relname = 'inventory'
            """
        )
        row = cur.fetchone()
        if row:
            # f = FULL, d = DEFAULT, n = NOTHING, i = INDEX
            identity_map = {"f": "FULL", "d": "DEFAULT", "n": "NOTHING", "i": "INDEX"}
            inventory_identity = identity_map.get(row[0], row[0])

    ok = len(orphans) == 0 and all(counts[t] >= 0 for t in SOURCE_TABLES)
    return {
        "ok": ok and not orphans,
        "row_counts": counts,
        "orphan_foreign_keys": orphans,
        "inventory_replica_identity": inventory_identity,
    }
