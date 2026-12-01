#!/usr/bin/env bash
# Verify snapshot (op=r) events exist on all seven ecommerce.public.* topics.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"
load_env
require_cmd docker
require_cmd jq

TIMEOUT_SECONDS="${SNAPSHOT_VERIFY_TIMEOUT_SECONDS:-300}"
MIN_EVENTS_PER_TOPIC="${SNAPSHOT_MIN_EVENTS:-1}"
deadline=$((SECONDS + TIMEOUT_SECONDS))

echo "Waiting up to ${TIMEOUT_SECONDS}s for snapshot events (op=r) on all 7 topics..."

check_topic() {
  local topic="$1"
  local tmp
  tmp="$(mktemp)"
  # Consume a bounded window from earliest; filter for snapshot reads.
  # </dev/null prevents docker from stealing the caller's stdin (while-read loop).
  docker compose -f "${REPO_ROOT}/docker-compose.yml" exec -T kafka \
    /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:19092 \
      --topic "${topic}" \
      --from-beginning \
      --timeout-ms 15000 \
      --max-messages 500 </dev/null > "${tmp}" 2>/dev/null || true

  local count
  count="$(jq -r 'select(.payload.op == "r" or .op == "r") | .payload.op // .op' "${tmp}" 2>/dev/null | grep -c '^r$' || true)"
  rm -f "${tmp}"
  echo "${count}"
}

while (( SECONDS < deadline )); do
  missing=0
  report=()
  while IFS= read -r topic; do
    count="$(check_topic "${topic}")"
    report+=("${topic}:${count}")
    if (( count < MIN_EVENTS_PER_TOPIC )); then
      missing=1
    fi
  done < <(cdc_topics)

  echo "  $(IFS=', '; echo "${report[*]}")"
  if [[ "${missing}" == "0" ]]; then
    echo "Snapshot verification passed for all 7 topics (op=r)."
    # Also print connector snapshot-ish status for evidence.
    curl -sf "$(connect_url)/connectors/$(connector_name)/status" | jq '{name, connector, tasks}' || true
    exit 0
  fi
  sleep 10
done

echo "ERROR: snapshot verification timed out" >&2
exit 1
