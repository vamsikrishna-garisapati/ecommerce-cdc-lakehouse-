"""Shared PostgreSQL connection helpers for migrate/seed CLIs."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"


def load_env() -> None:
    """Load `.env` from the repository root when present."""
    load_dotenv(REPO_ROOT / ".env")


def admin_conninfo() -> dict[str, str]:
    """Connection parameters for schema migrations (superuser)."""
    load_env()
    return {
        "host": os.getenv("SOURCE_DB_HOST", "127.0.0.1"),
        "port": os.getenv("SOURCE_DB_PORT", "5432"),
        "dbname": os.getenv("SOURCE_DB_NAME", os.getenv("POSTGRES_DB", "ecommerce")),
        "user": os.getenv("POSTGRES_USER", "postgres"),
        "password": os.getenv("POSTGRES_PASSWORD", ""),
    }


def app_conninfo() -> dict[str, str]:
    """Connection parameters for the application/seed role."""
    load_env()
    return {
        "host": os.getenv("SOURCE_DB_HOST", "127.0.0.1"),
        "port": os.getenv("SOURCE_DB_PORT", "5432"),
        "dbname": os.getenv("SOURCE_DB_NAME", "ecommerce"),
        "user": os.getenv("SOURCE_DB_USER", "ecommerce_app"),
        "password": os.getenv("SOURCE_DB_PASSWORD", ""),
    }


def connect_admin() -> psycopg.Connection:
    return psycopg.connect(**admin_conninfo())


def connect_app() -> psycopg.Connection:
    return psycopg.connect(**app_conninfo())
