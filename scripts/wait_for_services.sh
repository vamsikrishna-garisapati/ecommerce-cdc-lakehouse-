#!/usr/bin/env bash
# Wait for PostgreSQL, Kafka, Kafka Connect, and (optionally) MinIO health.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"
load_env
require_cmd curl
require_cmd docker

TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-180}"
SLEEP_SECONDS=5
WAIT_FOR_MINIO="${WAIT_FOR_MINIO:-0}"
deadline=$((SECONDS + TIMEOUT_SECONDS))

if [[ "${WAIT_FOR_MINIO}" == "1" ]]; then
  echo "Waiting up to ${TIMEOUT_SECONDS}s for postgres-source, kafka, kafka-connect, minio..."
else
  echo "Waiting up to ${TIMEOUT_SECONDS}s for postgres-source, kafka, kafka-connect..."
fi

minio_url() {
  local port="${MINIO_API_PORT:-9000}"
  echo "http://127.0.0.1:${port}/minio/health/live"
}

while (( SECONDS < deadline )); do
  pg_ok=0
  kafka_ok=0
  connect_ok=0
  minio_ok=0

  if docker compose -f "${REPO_ROOT}/docker-compose.yml" exec -T postgres-source \
      pg_isready -U "${POSTGRES_USER:-postgres}" -d "${POSTGRES_DB:-ecommerce}" >/dev/null 2>&1; then
    pg_ok=1
  fi

  if docker compose -f "${REPO_ROOT}/docker-compose.yml" exec -T kafka \
      /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list >/dev/null 2>&1; then
    kafka_ok=1
  fi

  if curl -sf "$(connect_url)/" >/dev/null 2>&1; then
    connect_ok=1
  fi

  if [[ "${WAIT_FOR_MINIO}" == "1" ]]; then
    if curl -sf "$(minio_url)" >/dev/null 2>&1; then
      minio_ok=1
    fi
    echo "  postgres=${pg_ok} kafka=${kafka_ok} connect=${connect_ok} minio=${minio_ok}"
  else
    minio_ok=1
    echo "  postgres=${pg_ok} kafka=${kafka_ok} connect=${connect_ok}"
  fi

  if [[ "${pg_ok}" == "1" && "${kafka_ok}" == "1" && "${connect_ok}" == "1" && "${minio_ok}" == "1" ]]; then
    echo "All required services are healthy."
    # Confirm Connect Java runtime is Temurin/OpenJDK 23 (not 27).
    java_line="$(docker compose -f "${REPO_ROOT}/docker-compose.yml" exec -T kafka-connect \
      java -version 2>&1 | head -n 1 || true)"
    echo "Kafka Connect JVM: ${java_line}"
    if echo "${java_line}" | grep -Eq 'version "?23([. "]|$)'; then
      echo "Connect Java 23 confirmed."
    else
      echo "WARNING: expected Connect Java 23; got: ${java_line}" >&2
    fi
    exit 0
  fi

  sleep "${SLEEP_SECONDS}"
done

echo "ERROR: timed out waiting for services" >&2
docker compose -f "${REPO_ROOT}/docker-compose.yml" ps >&2 || true
exit 1
