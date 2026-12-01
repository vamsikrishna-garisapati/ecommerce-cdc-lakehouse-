"""Simulator workload profiles."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SimulatorProfile:
    name: str
    # Relative weights for scenario selection (must sum > 0).
    weights: dict[str, int]
    description: str


PROFILES: dict[str, SimulatorProfile] = {
    "smoke": SimulatorProfile(
        name="smoke",
        weights={
            "customer_registration": 2,
            "customer_profile_change": 2,
            "product_price_change": 1,
            "new_order": 2,
            "payment_outcome": 2,
            "order_cancellation": 1,
            "stock_adjustment": 2,
            "controlled_delete": 1,
        },
        description="Short local CDC demonstration workload",
    ),
    "baseline": SimulatorProfile(
        name="baseline",
        weights={
            "customer_registration": 3,
            "customer_profile_change": 4,
            "product_price_change": 2,
            "new_order": 5,
            "payment_outcome": 4,
            "order_cancellation": 1,
            "stock_adjustment": 3,
            "controlled_delete": 1,
        },
        description="Heavier local demonstration / lag observation workload",
    ),
}


def get_profile(name: str) -> SimulatorProfile:
    key = name.strip().lower()
    if key not in PROFILES:
        supported = ", ".join(sorted(PROFILES))
        raise ValueError(f"Unknown simulator profile {name!r}. Supported: {supported}")
    return PROFILES[key]
