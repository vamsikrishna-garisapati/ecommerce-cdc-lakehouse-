"""Unit tests for transaction simulator scenarios and Postgres-only policy."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from ingestion.transaction_simulator.profiles import get_profile
from ingestion.transaction_simulator.scenarios import (
    ORDER_TRANSITIONS,
    PAYMENT_TRANSITIONS,
    SCENARIO_FUNCS,
    assert_valid_order_transition,
    money,
)


ROOT = Path(__file__).resolve().parents[2]
SIM_DIR = ROOT / "ingestion" / "transaction_simulator"


def test_profiles_exist():
    smoke = get_profile("smoke")
    baseline = get_profile("baseline")
    assert smoke.name == "smoke"
    assert set(smoke.weights) <= set(SCENARIO_FUNCS)
    assert set(baseline.weights) <= set(SCENARIO_FUNCS)


def test_unknown_profile_raises():
    with pytest.raises(ValueError):
        get_profile("nope")


def test_valid_order_transition():
    assert_valid_order_transition("pending", "cancelled")
    with pytest.raises(ValueError):
        assert_valid_order_transition("delivered", "pending")


def test_payment_transitions_match_source_statuses():
    allowed_statuses = {
        "initiated",
        "authorized",
        "captured",
        "failed",
        "partially_refunded",
        "refunded",
    }
    assert set(PAYMENT_TRANSITIONS) <= allowed_statuses
    for targets in PAYMENT_TRANSITIONS.values():
        assert targets <= allowed_statuses


def test_order_transitions_include_cancel_paths():
    assert "cancelled" in ORDER_TRANSITIONS["pending"]
    assert "cancelled" in ORDER_TRANSITIONS["confirmed"]
    assert ORDER_TRANSITIONS["cancelled"] == set()


def test_money_quantize():
    assert str(money("10.555")) == "10.56"


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                names.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            names.add(node.module.split(".")[0])
    return names


def test_simulator_code_does_not_import_kafka():
    """UT-SIM-006: simulator business writes go through PostgreSQL only."""
    forbidden = {"confluent_kafka", "kafka", "aiokafka"}
    for path in SIM_DIR.glob("*.py"):
        imported = _imported_modules(path)
        assert not (imported & forbidden), f"{path.name} imports {imported & forbidden}"


def test_all_documented_scenarios_registered():
    expected = {
        "customer_registration",
        "customer_profile_change",
        "product_price_change",
        "new_order",
        "payment_outcome",
        "order_cancellation",
        "stock_adjustment",
        "controlled_delete",
    }
    assert expected == set(SCENARIO_FUNCS)


def test_controlled_delete_like_pattern_escapes_percent_for_psycopg():
    """Literal LIKE wildcards must be %% so psycopg3 does not treat % as a placeholder."""
    src = (SIM_DIR / "scenarios.py").read_text(encoding="utf-8")
    assert "LIKE 'sim-del-%%'" in src
    assert "LIKE 'sim-del-%'" not in src.replace("LIKE 'sim-del-%%'", "")
