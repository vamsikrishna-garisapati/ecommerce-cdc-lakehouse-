#!/usr/bin/env bash
# Register or update the Debezium PostgreSQL connector (idempotent).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"
load_env
require_cmd curl
require_cmd jq

NAME="$(connector_name)"
CONNECT="$(connect_url)"
TEMPLATE="${REPO_ROOT}/ingestion/debezium/postgres-connector.template.json"
TMP_JSON="$(mktemp)"
trap 'rm -f "${TMP_JSON}"' EXIT

: "${CDC_DB_USER:?Set CDC_DB_USER in .env}"
: "${CDC_DB_PASSWORD:?Set CDC_DB_PASSWORD in .env}"
: "${SOURCE_DB_NAME:?Set SOURCE_DB_NAME in .env}"

# Inside Compose, Connect reaches Postgres via service DNS on internal 5432.
DB_HOST="${DEBEZIUM_DATABASE_HOSTNAME:-postgres-source}"
DB_PORT="${DEBEZIUM_DATABASE_PORT:-5432}"

jq \
  --arg host "${DB_HOST}" \
  --arg port "${DB_PORT}" \
  --arg user "${CDC_DB_USER}" \
  --arg pass "${CDC_DB_PASSWORD}" \
  --arg dbname "${SOURCE_DB_NAME}" \
  --arg name "${NAME}" \
  '
  .name = $name
  | .config["database.hostname"] = $host
  | .config["database.port"] = $port
  | .config["database.user"] = $user
  | .config["database.password"] = $pass
  | .config["database.dbname"] = $dbname
  ' \
  "${TEMPLATE}" > "${TMP_JSON}"

echo "Ensuring connector '${NAME}' at ${CONNECT}..."

status_code="$(curl -s -o /tmp/connector_get.json -w '%{http_code}' "${CONNECT}/connectors/${NAME}" || true)"
if [[ "${status_code}" == "200" ]]; then
  echo "Connector exists — updating configuration via PUT..."
  # PUT expects the config object only (not the wrapper with name).
  jq '.config' "${TMP_JSON}" | curl -sf -X PUT \
    -H 'Content-Type: application/json' \
    --data-binary @- \
    "${CONNECT}/connectors/${NAME}/config" >/dev/null
else
  echo "Creating connector..."
  curl -sf -X POST \
    -H 'Content-Type: application/json' \
    --data-binary @"${TMP_JSON}" \
    "${CONNECT}/connectors" >/dev/null
fi

echo "Polling connector/task status..."
deadline=$((SECONDS + ${CONNECTOR_READY_TIMEOUT_SECONDS:-180}))
while (( SECONDS < deadline )); do
  http_code="$(curl -s -o /tmp/connector_status.json -w '%{http_code}' "${CONNECT}/connectors/${NAME}/status" || true)"
  if [[ "${http_code}" != "200" ]]; then
    echo "  status HTTP ${http_code}; retrying..."
    sleep 3
    continue
  fi
  payload="$(cat /tmp/connector_status.json)"
  connector_state="$(echo "${payload}" | jq -r '.connector.state')"
  task_state="$(echo "${payload}" | jq -r '.tasks[0].state // "MISSING"')"
  echo "  connector=${connector_state} task=${task_state}"
  if [[ "${connector_state}" == "RUNNING" && "${task_state}" == "RUNNING" ]]; then
    echo "${payload}" | jq .
    echo "Connector '${NAME}' is RUNNING."
    exit 0
  fi
  if [[ "${connector_state}" == "FAILED" || "${task_state}" == "FAILED" ]]; then
    echo "ERROR: connector failed" >&2
    echo "${payload}" | jq . >&2
    docker compose -f "${REPO_ROOT}/docker-compose.yml" logs --tail=80 kafka-connect >&2 || true
    exit 1
  fi
  sleep 5
done

echo "ERROR: timed out waiting for connector RUNNING" >&2
curl -sf "${CONNECT}/connectors/${NAME}/status" | jq . >&2 || true
exit 1
