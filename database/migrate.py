"""Apply ordered SQL migrations to the source PostgreSQL database."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from database.db import MIGRATIONS_DIR, connect_admin


ENSURE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS public.schema_migrations (
    version     TEXT PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"""


def list_migrations(migrations_dir: Path = MIGRATIONS_DIR) -> list[Path]:
    return sorted(migrations_dir.glob("*.sql"))


SOURCE_TABLES = (
    "customers",
    "sellers",
    "products",
    "orders",
    "order_items",
    "payments",
    "inventory",
)


def applied_versions(conn) -> set[str]:
    with conn.cursor() as cur:
        cur.execute(ENSURE_TABLE_SQL)
        cur.execute("SELECT version FROM public.schema_migrations")
        return {row[0] for row in cur.fetchall()}


def grant_app_privileges(conn) -> None:
    import os

    from database.db import load_env

    load_env()
    app_user = os.getenv("SOURCE_DB_USER", "ecommerce_app")
    with conn.cursor() as cur:
        cur.execute(
            f"GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public TO {app_user}"
        )
        cur.execute(
            f"GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO {app_user}"
        )
        cur.execute(f"GRANT SELECT ON public.schema_migrations TO {app_user}")
        for table in SOURCE_TABLES:
            cur.execute(f"ALTER TABLE public.{table} OWNER TO {app_user}")


def apply_migrations(*, dry_run: bool = False) -> list[str]:
    migrations = list_migrations()
    if not migrations:
        raise FileNotFoundError(f"No migrations found in {MIGRATIONS_DIR}")

    applied: list[str] = []
    with connect_admin() as conn:
        conn.execute(ENSURE_TABLE_SQL)
        done = applied_versions(conn)
        for path in migrations:
            version = path.name
            if version in done:
                print(f"skip  {version}")
                continue
            sql = path.read_text(encoding="utf-8")
            print(f"apply {version}")
            if dry_run:
                applied.append(version)
                continue
            with conn.transaction():
                conn.execute(sql)
                conn.execute(
                    "INSERT INTO public.schema_migrations (version) VALUES (%s)",
                    (version,),
                )
            applied.append(version)
        if not dry_run:
            grant_app_privileges(conn)
            conn.commit()
    return applied


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Apply source PostgreSQL migrations")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print migrations that would be applied without executing them",
    )
    args = parser.parse_args(argv)
    try:
        applied = apply_migrations(dry_run=args.dry_run)
    except Exception as exc:  # noqa: BLE001 - CLI boundary
        print(f"Migration failed: {exc}", file=sys.stderr)
        return 1
    if not applied:
        print("All migrations already applied.")
    else:
        print(f"Applied {len(applied)} migration(s).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
