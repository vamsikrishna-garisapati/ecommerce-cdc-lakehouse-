"""Optional transaction-simulator DAG (manual trigger).

Runs the Postgres SQL workload via existing `make simulate-smoke` / CLI.
Paused by default; not on the five-minute processing cadence.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

try:
    from airflow.sdk import DAG
except ImportError:
    from airflow import DAG  # type: ignore

try:
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:
    from airflow.operators.bash import BashOperator  # type: ignore

REPO = Path("/opt/ecommerce")
STAGE = str(REPO / "scripts" / "orchestration" / "run_stage.sh")

with DAG(
    dag_id="ecommerce_simulate",
    description="Bounded Postgres transaction simulator (manual / optional)",
    default_args={
        "owner": "ecommerce-cdc",
        "depends_on_past": False,
        "retries": 0,
        "retry_delay": timedelta(minutes=1),
    },
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce-cdc", "m5", "simulator"],
) as dag:
    dag.doc_md = __doc__

    BashOperator(
        task_id="simulate_smoke",
        bash_command=f"bash '{STAGE}' simulate",
    )
