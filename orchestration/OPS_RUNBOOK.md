# Ops runbook — Orchestration (M5)

Operator guide to **trigger / monitor / retry / debug** the Airflow lakehouse DAG.
For component-level recovery (Postgres, Kafka, MinIO, Spark), see [`FAILURE_RECOVERY.md`](../FAILURE_RECOVERY.md).

## Services

| Service | Role | Port (loopback) |
|---|---|---|
| `postgres-airflow` | Airflow metadata (isolated from CDC source) | `5434` |
| `airflow-apiserver` | UI + REST API | `8080` |
| `airflow-scheduler` | Schedules / runs tasks (LocalExecutor) | — |
| `airflow-dag-processor` | Parses DAGs | — |

Default UI login: `airflow` / `airflow` (override via `_AIRFLOW_WWW_USER_*` in `.env`).

## Start / stop

```bash
make airflow-up          # init + apiserver + scheduler + dag-processor
make airflow-down        # stop Airflow overlay only (keeps CDC stack)
make airflow-ps
make airflow-logs
```

UI: http://127.0.0.1:8080

## DAGs

| DAG ID | Schedule | Purpose |
|---|---|---|
| `ecommerce_lakehouse` | `*/5 * * * *` (paused at creation) | health → ensure CDC → land bronze → process → verify → metrics |
| `ecommerce_simulate` | manual | optional `simulate-smoke` |

Unpause in the UI or:

```bash
make airflow-unpause DAG_ID=ecommerce_lakehouse
```

## Trigger

```bash
make airflow-trigger                         # ecommerce_lakehouse
make airflow-trigger DAG_ID=ecommerce_simulate
```

Or UI → DAG → Trigger.

## Monitor

1. Airflow UI: DAG run / task state, logs, retries.
2. Health: `make pipeline-health` or `CHECK_AIRFLOW=1 bash scripts/orchestration/check_pipeline_health.sh`
3. Metrics stub: `monitoring/metrics/last_run.json` after `publish_metrics`

## Retry

- Transient task failure: Airflow retries per DAG `default_args` (1 retry, 2 min delay for most stages).
- Clear a failed task in the UI and re-run; processing is idempotent (Iceberg MERGE + markers).
- Do **not** start a second concurrent writer (`max_active_runs=1`).
- After Iceberg commit but before marker: safe to re-run the same frozen inputs (see FAILURE_RECOVERY §7.x).

## Debug

| Symptom | Check |
|---|---|
| DAG import error | `make test-m5`; Airflow dag-processor logs: `make airflow-logs` |
| Task skipped / no Spark work in Docker | Expected: Spark/uv run on host. Run `make process-bronze` / `make verify-m4` on the host after landing Bronze. |
| Connector missing | `make cdc-prereqs && make register-connector` |
| Health fails | `make wait-m2`; Connect `8083`, MinIO `9000` |
| Metadata DB down | `docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps postgres-airflow` |
| Auth / JWT issues | Confirm `AIRFLOW__API_AUTH__JWT_SECRET` and Fernet key in `.env` |

## Host vs Docker execution

Airflow containers orchestrate and run health/metrics stages. **Bronze writer and Spark processing** need host JDK + `uv` (same as M2–M4). In `ORCHESTRATION_MODE=docker`, those stages log a host bridge message and exit 0 so the DAG remains demonstrable; for a full E2E processing run:

```bash
make up-m2 && make wait-m2
make airflow-up
# Land + process on host:
BRONZE_MAX_RUNTIME_SECONDS=90 make bronze-writer
make process-bronze && make verify-m4
make airflow-trigger
```

## Full demo

```bash
make m5-demo
```

## Destructive reset

`docker compose down --volumes` removes Airflow metadata **and** CDC volumes. Prefer `make airflow-down` for orchestration-only restarts.
