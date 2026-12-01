# PostgreSQL source container helpers

- `init/` scripts run once on first volume initialization.
- Logical replication settings (`wal_level=logical`, slot/sender capacity) are applied via Compose `command` `-c` overrides.
- Ordered migrations under `../migrations/` are applied by `02_apply_migrations.sh` and by `uv run ecommerce-migrate`.
