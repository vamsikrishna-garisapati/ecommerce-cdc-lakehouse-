#!/bin/bash
set -euo pipefail

# Apply ordered SQL migrations on first database initialization.
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<'EOSQL'
CREATE TABLE IF NOT EXISTS public.schema_migrations (
    version     TEXT PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
EOSQL

for migration in /migrations/*.sql; do
  version="$(basename "${migration}")"
  already_applied="$(
    psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" -Atc \
      "SELECT 1 FROM public.schema_migrations WHERE version = '${version}'"
  )"
  if [[ "${already_applied}" == "1" ]]; then
    echo "Skipping already-applied migration ${version}"
    continue
  fi
  echo "Applying migration ${version}"
  psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" -f "${migration}"
  psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" -c \
    "INSERT INTO public.schema_migrations (version) VALUES ('${version}')"
done

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${POSTGRES_DB}" <<EOSQL
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public TO ${SOURCE_DB_USER};
GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO ${SOURCE_DB_USER};
GRANT SELECT ON public.schema_migrations TO ${SOURCE_DB_USER};
ALTER TABLE public.customers OWNER TO ${SOURCE_DB_USER};
ALTER TABLE public.sellers OWNER TO ${SOURCE_DB_USER};
ALTER TABLE public.products OWNER TO ${SOURCE_DB_USER};
ALTER TABLE public.orders OWNER TO ${SOURCE_DB_USER};
ALTER TABLE public.order_items OWNER TO ${SOURCE_DB_USER};
ALTER TABLE public.payments OWNER TO ${SOURCE_DB_USER};
ALTER TABLE public.inventory OWNER TO ${SOURCE_DB_USER};
EOSQL
