# Monitoring (M5)

Proportional local ops hooks — not a full observability stack.

## Health

```bash
# Bash probe (used by Airflow health_check task)
bash scripts/orchestration/check_pipeline_health.sh

# Python probe
uv run python monitoring/healthcheck.py
uv run python monitoring/healthcheck.py --check-airflow --require-connector
```

Signals covered (ARCHITECTURE §16):

| Check | Source |
|---|---|
| Kafka Connect REST | `DEBEZIUM_CONNECT_URL/` |
| Debezium connector | `/connectors/<name>/status` |
| MinIO live | `/minio/health/live` |
| Airflow API (optional) | `/api/v2/monitor/health` |

## Metrics

After a successful `ecommerce_lakehouse` DAG run, `publish_metrics` writes:

- `monitoring/metrics/airflow_run.prom` — Prometheus textfile stub
- `monitoring/metrics/last_run.json` — last run metadata

Scraping is optional (node_exporter textfile collector or `curl` the file). Dashboarding is not an MVP dependency.

## Structured logs

Pipeline components already use Python `logging`. Orchestration stage scripts emit JSON lines with `component`, `stage`, and timestamps. Do not log secrets or real PII.
