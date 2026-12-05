#!/usr/bin/env bash
# Lightweight health probe for CDC + object-store dependencies (M5 ops).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -n "${ECOMMERCE_REPO:-}" && -d "${ECOMMERCE_REPO}" ]]; then
  REPO_ROOT="${ECOMMERCE_REPO}"
else
  REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
fi

# shellcheck disable=SC1091
if [[ -f "${REPO_ROOT}/scripts/lib.sh" ]]; then
  source "${REPO_ROOT}/scripts/lib.sh"
  load_env || true
fi

CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://127.0.0.1:8083}"
MINIO_PORT="${MINIO_API_PORT:-9000}"
# Inside Airflow containers (ECOMMERCE_REPO mount), reach host-published ports via gateway.
IN_AIRFLOW_CONTAINER=0
if [[ -f /.dockerenv ]] || [[ "${ECOMMERCE_REPO:-}" == /opt/ecommerce ]]; then
  IN_AIRFLOW_CONTAINER=1
fi
MINIO_HOST_DEFAULT="127.0.0.1"
if [[ "${IN_AIRFLOW_CONTAINER}" == "1" ]]; then
  MINIO_HOST_DEFAULT="host.docker.internal"
  if [[ "${CONNECT_URL}" == *"127.0.0.1"* ]] || [[ "${CONNECT_URL}" == *"localhost"* ]]; then
    CONNECT_URL="http://host.docker.internal:${CONNECT_HOST_PORT:-8083}"
  fi
fi
if [[ "${OBJECT_STORE_ENDPOINT:-}" == http* ]] && [[ "${IN_AIRFLOW_CONTAINER}" != "1" ]]; then
  MINIO_URL="${OBJECT_STORE_ENDPOINT%/}/minio/health/live"
elif [[ "${IN_AIRFLOW_CONTAINER}" == "1" ]]; then
  MINIO_URL="http://${MINIO_HOST_DEFAULT}:${MINIO_PORT}/minio/health/live"
else
  MINIO_URL="http://${MINIO_HOST_DEFAULT}:${MINIO_PORT}/minio/health/live"
fi

AIRFLOW_UI="${AIRFLOW_HEALTH_URL:-http://127.0.0.1:${AIRFLOW_UI_PORT:-8080}/api/v2/monitor/health}"

failures=0

check() {
  local name="$1"
  local url="$2"
  if curl -sf --max-time 5 "${url}" >/dev/null 2>&1; then
    printf '{"component":"health","check":"%s","status":"ok","url":"%s"}\n' "${name}" "${url}"
  else
    printf '{"component":"health","check":"%s","status":"fail","url":"%s"}\n' "${name}" "${url}" >&2
    failures=$((failures + 1))
  fi
}

check "kafka_connect" "${CONNECT_URL}/"
check "minio" "${MINIO_URL}"

# Airflow self-check is optional (may not be up during unit tests).
if [[ "${CHECK_AIRFLOW:-0}" == "1" ]]; then
  check "airflow_api" "${AIRFLOW_UI}"
fi

# Connector status when registered.
NAME="${DEBEZIUM_CONNECTOR_NAME:-ecommerce-postgres-connector}"
if curl -sf --max-time 5 "${CONNECT_URL}/connectors/${NAME}/status" >/dev/null 2>&1; then
  printf '{"component":"health","check":"debezium_connector","status":"ok","name":"%s"}\n' "${NAME}"
else
  printf '{"component":"health","check":"debezium_connector","status":"absent_or_down","name":"%s"}\n' "${NAME}"
fi

if (( failures > 0 )); then
  echo "ERROR: ${failures} health check(s) failed" >&2
  exit 1
fi
echo "Pipeline health checks passed."
