#!/usr/bin/env bash
# Apply one committed insert/update/delete and verify Kafka ops c/u/d.
# Do not start the transaction simulator; this is a controlled single-row demo.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/lib.sh"
load_env
require_cmd docker
require_cmd jq
require_cmd uv

TOPIC="ecommerce.public.sellers"
MARKER="m1-$(date +%s)"
TIMEOUT_SECONDS="${CDC_OPS_VERIFY_TIMEOUT_SECONDS:-120}"

echo "Applying committed INSERT/UPDATE/DELETE on public.sellers (marker=${MARKER})..."

SELLER_ID="$(
  CDC_VERIFY_MARKER="${MARKER}" uv run --directory "${REPO_ROOT}" python - <<'PY'
from __future__ import annotations

import os

from database.db import connect_app, load_env

load_env()
marker = os.environ["CDC_VERIFY_MARKER"]
email = f"cdc.verify.{marker}@example.com"

with connect_app() as conn:
    with conn.transaction():
        row = conn.execute(
            """
            INSERT INTO public.sellers (
                seller_name, seller_email, city, state, country_code, is_active
            ) VALUES (
                %s, %s, 'CDC City', 'TS', 'IN', TRUE
            )
            RETURNING seller_id
            """,
            (f"CDC Verify {marker}", email),
        ).fetchone()
        seller_id = int(row[0])

    with conn.transaction():
        conn.execute(
            """
            UPDATE public.sellers
            SET city = 'CDC Updated City'
            WHERE seller_id = %s
            """,
            (seller_id,),
        )

    with conn.transaction():
        conn.execute("DELETE FROM public.sellers WHERE seller_id = %s", (seller_id,))

print(seller_id)
PY
)"

echo "Committed changes for seller_id=${SELLER_ID}; waiting for Kafka ops c/u/d on ${TOPIC}..."

deadline=$((SECONDS + TIMEOUT_SECONDS))
found_c=0
found_u=0
found_d=0

while (( SECONDS < deadline )); do
  tmp="$(mktemp)"
  docker compose -f "${REPO_ROOT}/docker-compose.yml" exec -T kafka \
    /opt/kafka/bin/kafka-console-consumer.sh \
      --bootstrap-server localhost:19092 \
      --topic "${TOPIC}" \
      --from-beginning \
      --timeout-ms 20000 \
      --max-messages 2000 </dev/null > "${tmp}" 2>/dev/null || true

  # Match events for this seller_id across schema-less Debezium envelopes.
  ops="$(
    jq -r --argjson sid "${SELLER_ID}" '
      (if .payload then .payload else . end) as $e
      | select(($e.after.seller_id // $e.before.seller_id) == $sid)
      | $e.op
    ' "${tmp}" 2>/dev/null || true
  )"
  rm -f "${tmp}"

  if echo "${ops}" | grep -q '^c$'; then found_c=1; fi
  if echo "${ops}" | grep -q '^u$'; then found_u=1; fi
  if echo "${ops}" | grep -q '^d$'; then found_d=1; fi

  echo "  seller_id=${SELLER_ID} ops_found c=${found_c} u=${found_u} d=${found_d}"
  if [[ "${found_c}" == "1" && "${found_u}" == "1" && "${found_d}" == "1" ]]; then
    echo "Live CDC verification passed (c/u/d visible on ${TOPIC})."
    echo "Sample ops for seller_id=${SELLER_ID}:"
    echo "${ops}" | sort | uniq -c
    exit 0
  fi
  sleep 5
done

echo "ERROR: timed out waiting for c/u/d events for seller_id=${SELLER_ID}" >&2
exit 1
