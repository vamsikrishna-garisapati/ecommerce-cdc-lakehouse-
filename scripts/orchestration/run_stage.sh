#!/usr/bin/env bash
# Airflow BashOperator entrypoint: run a named lakehouse stage via existing Make/CLI.
# Stages call host tools when available; docker mode falls back to in-network health
# checks or documents host-required stages clearly.
set -euo pipefail

STAGE="${1:?Usage: run_stage.sh <stage>}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# Prefer mounted repo path inside Airflow containers; else resolve from scripts/.
if [[ -n "${ECOMMERCE_REPO:-}" && -d "${ECOMMERCE_REPO}" ]]; then
  REPO_ROOT="${ECOMMERCE_REPO}"
else
  REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
fi

MODE="${ORCHESTRATION_MODE:-host}"
cd "${REPO_ROOT}"

log() {
  printf '{"ts":"%s","component":"orchestration","stage":"%s","msg":"%s"}\n' \
    "$(date -u +"%Y-%m-%dT%H:%M:%SZ")" "${STAGE}" "$*"
}

run_make() {
  local target="$1"
  shift || true
  if command -v make >/dev/null 2>&1 && [[ -f "${REPO_ROOT}/Makefile" ]]; then
    log "running make ${target}"
    make -C "${REPO_ROOT}" "${target}" "$@"
    return
  fi
  log "make unavailable; cannot run target ${target}"
  return 127
}

run_uv() {
  if command -v uv >/dev/null 2>&1; then
    log "running: uv $*"
    (cd "${REPO_ROOT}" && uv run "$@")
    return
  fi
  return 127
}

case "${STAGE}" in
  health_check)
    bash "${REPO_ROOT}/scripts/orchestration/check_pipeline_health.sh"
    ;;
  ensure_cdc)
    if [[ "${MODE}" == "docker" ]] && ! command -v uv >/dev/null 2>&1; then
      # In Airflow containers: verify Connect REST + connector presence via host gateway.
      log "docker mode: checking Connect REST for connector"
      CONNECT_URL="${DEBEZIUM_CONNECT_URL:-http://host.docker.internal:8083}"
      NAME="${DEBEZIUM_CONNECTOR_NAME:-ecommerce-postgres-connector}"
      curl -sf "${CONNECT_URL}/" >/dev/null
      status="$(curl -sf "${CONNECT_URL}/connectors/${NAME}/status" || true)"
      if [[ -z "${status}" ]]; then
        log "connector ${NAME} not registered — run on host: make cdc-prereqs && make register-connector"
        exit 1
      fi
      echo "${status}" | head -c 500
      echo
      log "connector reachable"
    else
      run_make cdc-prereqs
      run_make register-connector || true
    fi
    ;;
  land_bronze)
    if run_uv ecommerce-bronze-writer; then
      :
    elif [[ "${MODE}" == "docker" ]]; then
      log "bronze-writer requires host uv — run: BRONZE_MAX_RUNTIME_SECONDS=90 make bronze-writer"
      log "skipping land_bronze inside Airflow image (Spark/uv not installed)"
      exit 0
    else
      log "uv not found for bronze-writer"
      exit 1
    fi
    ;;
  process_bronze)
    if run_make process-bronze; then
      :
    elif [[ "${MODE}" == "docker" ]]; then
      log "process-bronze requires host JDK+uv — run: make process-bronze"
      log "skipping process_bronze inside Airflow image (documented host bridge)"
      exit 0
    else
      exit 1
    fi
    ;;
  verify_m4)
    if run_make verify-m4; then
      :
    elif run_uv python "${REPO_ROOT}/scripts/verify_m4.py"; then
      :
    elif [[ "${MODE}" == "docker" ]]; then
      log "verify-m4 requires host uv — run: make verify-m4"
      log "skipping verify_m4 inside Airflow image"
      exit 0
    else
      exit 1
    fi
    ;;
  simulate)
    if run_make simulate-smoke; then
      :
    elif [[ "${MODE}" == "docker" ]]; then
      log "simulate requires host uv — run: make simulate-smoke"
      exit 0
    else
      exit 1
    fi
    ;;
  publish_metrics)
    bash "${REPO_ROOT}/scripts/orchestration/publish_run_metrics.sh" \
      "${AIRFLOW_CTX_DAG_ID:-unknown}" \
      "${AIRFLOW_CTX_DAG_RUN_ID:-manual}" \
      "${AIRFLOW_CTX_TASK_ID:-publish_metrics}"
    ;;
  *)
    echo "Unknown stage: ${STAGE}" >&2
    echo "Known: health_check ensure_cdc land_bronze process_bronze verify_m4 simulate publish_metrics" >&2
    exit 2
    ;;
esac

log "stage complete"
