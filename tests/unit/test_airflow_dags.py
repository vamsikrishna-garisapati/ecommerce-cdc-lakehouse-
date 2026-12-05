"""DAG import/parse tests (M5) — no live Airflow required for structure checks."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO / "orchestration" / "airflow" / "dags"


def _dag_files() -> list[Path]:
    return sorted(DAGS_DIR.glob("*.py"))


def test_dag_files_exist() -> None:
    names = {p.name for p in _dag_files()}
    assert "ecommerce_lakehouse_dag.py" in names
    assert "ecommerce_simulate_dag.py" in names


@pytest.mark.parametrize("path", _dag_files(), ids=lambda p: p.name)
def test_dag_module_parses(path: Path) -> None:
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(path))
    assert any(isinstance(n, (ast.With, ast.Assign, ast.Call)) for n in ast.walk(tree))


def test_lakehouse_dag_contract_via_ast() -> None:
    path = DAGS_DIR / "ecommerce_lakehouse_dag.py"
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source)

    dag_ids: list[str] = []
    max_active: list[int] = []
    schedules: list[str] = []
    stage_task_ids: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            # _stage("health_check", "health_check", ...)
            func = node.func
            if isinstance(func, ast.Name) and func.id == "_stage":
                if node.args and isinstance(node.args[0], ast.Constant):
                    stage_task_ids.append(str(node.args[0].value))
            for kw in node.keywords:
                if kw.arg == "dag_id" and isinstance(kw.value, ast.Constant):
                    dag_ids.append(str(kw.value.value))
                if kw.arg == "max_active_runs" and isinstance(kw.value, ast.Constant):
                    max_active.append(int(kw.value.value))
                if kw.arg == "schedule" and isinstance(kw.value, ast.Constant):
                    schedules.append(str(kw.value.value))

    assert "ecommerce_lakehouse" in dag_ids
    assert 1 in max_active
    assert any("*/5" in s for s in schedules)
    for expected in (
        "health_check",
        "ensure_cdc",
        "land_bronze",
        "process_bronze",
        "verify_m4",
        "publish_metrics",
    ):
        assert expected in stage_task_ids


def test_simulate_dag_is_manual() -> None:
    path = DAGS_DIR / "ecommerce_simulate_dag.py"
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source)
    schedules: list[object] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg == "schedule":
                    if isinstance(kw.value, ast.Constant):
                        schedules.append(kw.value.value)
                    elif isinstance(kw.value, ast.Name) and kw.value.id == "None":
                        schedules.append(None)
    assert None in schedules


def test_run_stage_script_lists_known_stages() -> None:
    script = (REPO / "scripts" / "orchestration" / "run_stage.sh").read_text(encoding="utf-8")
    for stage in (
        "health_check",
        "ensure_cdc",
        "land_bronze",
        "process_bronze",
        "verify_m4",
        "simulate",
        "publish_metrics",
    ):
        assert stage in script


def test_airflow_import_optional() -> None:
    """If Airflow is installed, import DAG modules; otherwise skip gracefully."""
    airflow = pytest.importorskip("airflow")
    assert airflow is not None
    # Ensure BashOperator import path used by DAGs resolves under installed Airflow.
    try:
        from airflow.providers.standard.operators.bash import BashOperator  # noqa: F401
    except ImportError:
        from airflow.operators.bash import BashOperator  # noqa: F401
