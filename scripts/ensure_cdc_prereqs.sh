#!/usr/bin/env bash
# Create CDC role + publication if missing (safe for existing M0 volumes).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"
load_env
require_cmd docker

CDC_USER="${CDC_DB_USER:-ecommerce_cdc}"
CDC_PASS="${CDC_DB_PASSWORD:?Set CDC_DB_PASSWORD in .env}"
DB_NAME="${SOURCE_DB_NAME:-ecommerce}"
PUB_NAME="${DEBEZIUM_PUBLICATION_NAME:-dbz_ecommerce_publication}"

echo "Ensuring CDC role '${CDC_USER}' and publication '${PUB_NAME}'..."

docker compose -f "${REPO_ROOT}/docker-compose.yml" exec -T \
  -e CDC_USER="${CDC_USER}" \
  -e CDC_PASS="${CDC_PASS}" \
  -e DB_NAME="${DB_NAME}" \
  -e PUB_NAME="${PUB_NAME}" \
  postgres-source bash -s <<'EOS'
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<SQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '${CDC_USER}') THEN
        CREATE ROLE ${CDC_USER} LOGIN REPLICATION PASSWORD '${CDC_PASS}';
    ELSE
        ALTER ROLE ${CDC_USER} WITH LOGIN REPLICATION PASSWORD '${CDC_PASS}';
    END IF;
END
\$\$;

GRANT CONNECT ON DATABASE ${DB_NAME} TO ${CDC_USER};
GRANT USAGE ON SCHEMA public TO ${CDC_USER};
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ${CDC_USER};
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO ${CDC_USER};
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO ${CDC_USER};
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON SEQUENCES TO ${CDC_USER};
GRANT CREATE ON DATABASE ${DB_NAME} TO ${CDC_USER};
SQL

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<SQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = '${PUB_NAME}') THEN
        -- inventory REPLICA IDENTITY FULL + quantity_available GENERATED requires
        -- publish_generated_columns=stored (PostgreSQL 18 logical replication).
        CREATE PUBLICATION ${PUB_NAME}
        FOR TABLE
            public.customers,
            public.sellers,
            public.products,
            public.orders,
            public.order_items,
            public.payments,
            public.inventory
        WITH (publish_generated_columns = stored);
    ELSE
        ALTER PUBLICATION ${PUB_NAME}
            SET (publish_generated_columns = stored);
    END IF;
END
\$\$;
SQL

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" -c \
  "SELECT name, setting FROM pg_settings WHERE name IN ('wal_level','max_replication_slots','max_wal_senders');"
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" -c \
  "SELECT pubname, puballtables, pubgencols FROM pg_publication WHERE pubname = '${PUB_NAME}';"
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" -c \
  "SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = '${PUB_NAME}' ORDER BY tablename;"
EOS

echo "CDC prerequisites ready."
