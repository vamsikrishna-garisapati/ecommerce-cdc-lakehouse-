#!/usr/bin/env bash
# Emit a Prometheus textfile / JSON run metrics stub after a DAG stage succeeds.
set -euo pipefail

DAG_ID="${1:-unknown}"
RUN_ID="${2:-manual}"
TASK_ID="${3:-publish_metrics}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -n "${ECOMMERCE_REPO:-}" && -d "${ECOMMERCE_REPO}" ]]; then
  REPO_ROOT="${ECOMMERCE_REPO}"
else
  REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
fi

METRICS_DIR="${REPO_ROOT}/monitoring/metrics"
mkdir -p "${METRICS_DIR}" 2>/dev/null || METRICS_DIR="/tmp/ecommerce-cdc-metrics"
mkdir -p "${METRICS_DIR}"

TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
EPOCH="$(date -u +%s)"
SAFE_RUN="$(echo "${RUN_ID}" | tr -c 'A-Za-z0-9_.-' '_')"
OUT_PROM="${METRICS_DIR}/airflow_run.prom"
OUT_JSON="${METRICS_DIR}/last_run.json"

cat > "${OUT_PROM}" <<EOF
# HELP ecommerce_cdc_airflow_run_timestamp_seconds Last successful orchestration publish time.
# TYPE ecommerce_cdc_airflow_run_timestamp_seconds gauge
ecommerce_cdc_airflow_run_timestamp_seconds{dag_id="${DAG_ID}",task_id="${TASK_ID}"} ${EPOCH}
# HELP ecommerce_cdc_airflow_run_info Info gauge for last run id.
# TYPE ecommerce_cdc_airflow_run_info gauge
ecommerce_cdc_airflow_run_info{dag_id="${DAG_ID}",run_id="${SAFE_RUN}"} 1
EOF

cat > "${OUT_JSON}" <<EOF
{
  "dag_id": "${DAG_ID}",
  "run_id": "${RUN_ID}",
  "task_id": "${TASK_ID}",
  "published_at": "${TS}",
  "epoch_seconds": ${EPOCH}
}
EOF

printf '{"component":"metrics","event":"publish_run_metrics","dag_id":"%s","run_id":"%s","path":"%s"}\n' \
  "${DAG_ID}" "${RUN_ID}" "${OUT_PROM}"
