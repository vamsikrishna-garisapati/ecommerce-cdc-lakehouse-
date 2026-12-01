#!/usr/bin/env bash
# Shared helpers for M1 CDC scripts.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

load_env() {
  if [[ -f "${REPO_ROOT}/.env" ]]; then
    set -a
    # shellcheck disable=SC1091
    source "${REPO_ROOT}/.env"
    set +a
  fi
}

require_cmd() {
  local cmd="$1"
  if ! command -v "${cmd}" >/dev/null 2>&1; then
    echo "ERROR: required command '${cmd}' not found on PATH" >&2
    exit 1
  fi
}

connect_url() {
  echo "${DEBEZIUM_CONNECT_URL:-http://127.0.0.1:8083}"
}

kafka_bootstrap_host() {
  echo "${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}"
}

cdc_topics() {
  cat <<'EOF'
ecommerce.public.customers
ecommerce.public.sellers
ecommerce.public.products
ecommerce.public.orders
ecommerce.public.order_items
ecommerce.public.payments
ecommerce.public.inventory
EOF
}

connector_name() {
  echo "${DEBEZIUM_CONNECTOR_NAME:-ecommerce-postgres-connector}"
}
