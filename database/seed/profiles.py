"""Seed volume profiles for smoke and baseline (benchmark reserved for later)."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SeedProfile:
    name: str
    customers: int
    sellers: int
    products: int
    orders: int
    # Dependent counts are targets; generator may land slightly above for realism.
    order_items_min: int
    payments_min: int
    inventory_per_product: int
    warehouse_codes: tuple[str, ...]
    avg_items_per_order: float
    avg_payments_per_order: float


PROFILE_TARGETS: dict[str, SeedProfile] = {
    "smoke": SeedProfile(
        name="smoke",
        customers=20,
        sellers=5,
        products=15,
        orders=30,
        order_items_min=45,
        payments_min=30,
        inventory_per_product=1,
        warehouse_codes=("WH-001",),
        avg_items_per_order=2.0,
        avg_payments_per_order=1.1,
    ),
    "baseline": SeedProfile(
        name="baseline",
        customers=10_000,
        sellers=500,
        products=2_000,
        orders=25_000,
        order_items_min=50_000,
        payments_min=30_000,
        inventory_per_product=1,
        warehouse_codes=("WH-001",),
        avg_items_per_order=2.2,
        avg_payments_per_order=1.25,
    ),
}


def get_profile(name: str) -> SeedProfile:
    key = name.strip().lower()
    if key not in PROFILE_TARGETS:
        supported = ", ".join(sorted(PROFILE_TARGETS))
        raise ValueError(f"Unknown seed profile {name!r}. Supported: {supported}")
    return PROFILE_TARGETS[key]
