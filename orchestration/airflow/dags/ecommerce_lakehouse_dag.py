"""Main lakehouse processing DAG (M5).

Orchestrates existing Make/CLI stages; does not reimplement Spark/Bronze logic.
Schedule defaults to every 5 minutes (ARCHITECTURE §10 / PRD processing trigger).
max_active_runs=1 serializes writers against the shared Iceberg table set.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

try:
    from airflow.sdk import DAG
except ImportError:  # Airflow 2.x / partial installs
    from airflow import DAG  # type: ignore

try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator  # type: ignore

REPO = Path("/opt/ecommerce")
STAGE = str(REPO / "scripts" / "orchestration" / "run_stage.sh")

DEFAULT_ARGS = {
    "owner": "ecommerce-cdc",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def _stage(task_id: str, stage: str, retries: int | None = None) -> BashOperator:
    kwargs: dict = {
        "task_id": task_id,
        "bash_command": (
            f"export AIRFLOW_CTX_DAG_ID='{{{{ dag.dag_id }}}}'; "
            f"export AIRFLOW_CTX_DAG_RUN_ID='{{{{ run_id }}}}'; "
            f"export AIRFLOW_CTX_TASK_ID='{task_id}'; "
            f"bash '{STAGE}' {stage}"
        ),
    }
    if retries is not None:
        kwargs["retries"] = retries
    return BashOperator(**kwargs)


with DAG(
    dag_id="ecommerce_lakehouse",
    description="CDC lakehouse: health → CDC ensure → bronze land → process → verify → metrics",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce-cdc", "m5", "lakehouse"],
) as dag:
    dag.doc_md = __doc__

    health = _stage("health_check", "health_check", retries=2)
    ensure_cdc = _stage("ensure_cdc", "ensure_cdc", retries=1)
    land_bronze = _stage("land_bronze", "land_bronze", retries=1)
    process_bronze = _stage("process_bronze", "process_bronze", retries=1)
    verify_m4 = _stage("verify_m4", "verify_m4", retries=0)
    publish_metrics = _stage("publish_metrics", "publish_metrics", retries=0)

    health >> ensure_cdc >> land_bronze >> process_bronze >> verify_m4 >> publish_metrics
