"""Business SQL scenarios executed against PostgreSQL only (never Kafka)."""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import psycopg


@dataclass(frozen=True)
class ScenarioResult:
    scenario: str
    ok: bool
    operations: list[dict[str, Any]]
    detail: str = ""


def money(value: float | Decimal) -> Decimal:
    return Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def utcnow() -> datetime:
    return datetime.now(tz=UTC)


ORDER_TRANSITIONS: dict[str, set[str]] = {
    "pending": {"confirmed", "cancelled"},
    "confirmed": {"processing", "cancelled"},
    "processing": {"shipped", "cancelled"},
    "shipped": {"delivered", "returned"},
    "delivered": {"returned"},
    "cancelled": set(),
    "returned": set(),
}

PAYMENT_TRANSITIONS: dict[str, set[str]] = {
    "initiated": {"authorized", "failed"},
    "authorized": {"captured", "failed"},
    "captured": {"partially_refunded", "refunded"},
    "partially_refunded": {"refunded"},
    "failed": set(),
    "refunded": set(),
}


def _fetchone(cur, sql: str, params: tuple | list | None = None) -> Any:
    cur.execute(sql, params or ())
    return cur.fetchone()


def customer_registration(
    conn: psycopg.Connection, rng: random.Random
) -> ScenarioResult:
    suffix = uuid.uuid4().hex[:10]
    email = f"sim.customer.{suffix}@example.test"
    name = f"Sim Customer {suffix[:6]}"
    city = rng.choice(("Bengaluru", "Pune", "Hyderabad", "Chennai", "Mumbai"))
    state = rng.choice(("KA", "MH", "TS", "TN"))
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO public.customers
              (name, email, city, state, country_code, is_active)
            VALUES (%s, %s, %s, %s, 'IN', TRUE)
            RETURNING customer_id
            """,
            (name, email, city, state),
        )
        customer_id = cur.fetchone()[0]
    conn.commit()
    return ScenarioResult(
        scenario="customer_registration",
        ok=True,
        operations=[{"table": "customers", "op": "c", "customer_id": customer_id}],
    )


def customer_profile_change(
    conn: psycopg.Connection, rng: random.Random
) -> ScenarioResult:
    with conn.cursor() as cur:
        row = _fetchone(
            cur,
            """
            SELECT customer_id, name, email, city
            FROM public.customers
            WHERE is_active = TRUE
            ORDER BY random()
            LIMIT 1
            """,
        )
        if row is None:
            return ScenarioResult(
                "customer_profile_change", False, [], "no active customers"
            )
        customer_id, name, email, city = row
        mode = rng.choice(("name", "email", "city", "state_only"))
        if mode == "name":
            new_name = f"{name} Updated"
            cur.execute(
                "UPDATE public.customers SET name = %s WHERE customer_id = %s",
                (new_name, customer_id),
            )
            detail = "tracked:name"
        elif mode == "email":
            new_email = f"sim.updated.{customer_id}.{uuid.uuid4().hex[:6]}@example.test"
            cur.execute(
                "UPDATE public.customers SET email = %s WHERE customer_id = %s",
                (new_email, customer_id),
            )
            detail = "tracked:email"
        elif mode == "city":
            new_city = rng.choice(("Bengaluru", "Pune", "Hyderabad", "Chennai", "Mumbai"))
            cur.execute(
                "UPDATE public.customers SET city = %s WHERE customer_id = %s",
                (new_city, customer_id),
            )
            detail = "tracked:city"
        else:
            # Non-tracked attribute — should not create SCD2 version.
            cur.execute(
                "UPDATE public.customers SET state = %s WHERE customer_id = %s",
                (rng.choice(("KA", "MH", "TS", "TN", "DL")), customer_id),
            )
            detail = "non_tracked:state"
    conn.commit()
    return ScenarioResult(
        scenario="customer_profile_change",
        ok=True,
        operations=[{"table": "customers", "op": "u", "customer_id": customer_id}],
        detail=detail,
    )


def product_price_change(
    conn: psycopg.Connection, rng: random.Random
) -> ScenarioResult:
    with conn.cursor() as cur:
        row = _fetchone(
            cur,
            """
            SELECT product_id, unit_price
            FROM public.products
            WHERE is_active = TRUE
            ORDER BY random()
            LIMIT 1
            """,
        )
        if row is None:
            return ScenarioResult("product_price_change", False, [], "no products")
        product_id, unit_price = row
        delta = money(rng.choice((-5, -2, 2, 5, 10)))
        new_price = max(money("1.00"), money(unit_price) + delta)
        cur.execute(
            "UPDATE public.products SET unit_price = %s WHERE product_id = %s",
            (new_price, product_id),
        )
    conn.commit()
    return ScenarioResult(
        scenario="product_price_change",
        ok=True,
        operations=[{"table": "products", "op": "u", "product_id": product_id}],
    )


def new_order(conn: psycopg.Connection, rng: random.Random) -> ScenarioResult:
    with conn.cursor() as cur:
        customer = _fetchone(
            cur,
            "SELECT customer_id FROM public.customers WHERE is_active = TRUE ORDER BY random() LIMIT 1",
        )
        cur.execute(
            """
            SELECT product_id, unit_price, currency
            FROM public.products
            WHERE is_active = TRUE
            ORDER BY random()
            LIMIT %s
            """,
            (rng.randint(1, 3),),
        )
        product_rows = cur.fetchall()
        if customer is None or not product_rows:
            return ScenarioResult("new_order", False, [], "missing customer/products")
        customer_id = customer[0]
        currency = product_rows[0][2]
        subtotal = money(0)
        item_specs: list[tuple[int, int, Decimal]] = []
        for product_id, unit_price, _currency in product_rows:
            qty = rng.randint(1, 3)
            price = money(unit_price)
            item_specs.append((product_id, qty, price))
            subtotal += money(qty * price)
        tax = money(subtotal * Decimal("0.05"))
        shipping = money(rng.choice((0, 25, 49)))
        discount = money(0)
        order_total = money(subtotal + tax + shipping - discount)
        cur.execute(
            """
            INSERT INTO public.orders (
              customer_id, order_status, currency,
              subtotal_amount, tax_amount, shipping_amount, discount_amount, order_total
            ) VALUES (%s, 'pending', %s, %s, %s, %s, %s, %s)
            RETURNING order_id
            """,
            (customer_id, currency, subtotal, tax, shipping, discount, order_total),
        )
        order_id = cur.fetchone()[0]
        ops: list[dict[str, Any]] = [
            {"table": "orders", "op": "c", "order_id": order_id}
        ]
        for product_id, qty, price in item_specs:
            cur.execute(
                """
                INSERT INTO public.order_items (
                  order_id, product_id, quantity, unit_price, discount_amount
                ) VALUES (%s, %s, %s, %s, 0)
                RETURNING order_item_id
                """,
                (order_id, product_id, qty, price),
            )
            item_id = cur.fetchone()[0]
            ops.append(
                {"table": "order_items", "op": "c", "order_item_id": item_id}
            )
    conn.commit()
    return ScenarioResult(scenario="new_order", ok=True, operations=ops)


def payment_outcome(conn: psycopg.Connection, rng: random.Random) -> ScenarioResult:
    with conn.cursor() as cur:
        row = _fetchone(
            cur,
            """
            SELECT payment_id, payment_status, amount, refunded_amount
            FROM public.payments
            ORDER BY random()
            LIMIT 1
            """,
        )
        if row is None:
            # Create a payment for a random order if none exist.
            order = _fetchone(
                cur,
                """
                SELECT order_id, order_total, currency
                FROM public.orders
                WHERE order_status NOT IN ('cancelled', 'returned')
                ORDER BY random()
                LIMIT 1
                """,
            )
            if order is None:
                return ScenarioResult("payment_outcome", False, [], "no orders")
            order_id, amount, currency = order
            method = rng.choice(
                ("upi", "card", "net_banking", "wallet", "cash_on_delivery")
            )
            cur.execute(
                """
                INSERT INTO public.payments (
                  order_id, provider_reference, payment_method, payment_status,
                  amount, refunded_amount, currency
                ) VALUES (%s, %s, %s, 'initiated', %s, 0, %s)
                RETURNING payment_id
                """,
                (
                    order_id,
                    f"sim-{uuid.uuid4().hex[:16]}",
                    method,
                    amount,
                    currency,
                ),
            )
            payment_id = cur.fetchone()[0]
            conn.commit()
            return ScenarioResult(
                scenario="payment_outcome",
                ok=True,
                operations=[{"table": "payments", "op": "c", "payment_id": payment_id}],
                detail="created_initiated",
            )

        payment_id, status, amount, refunded = row
        allowed = sorted(PAYMENT_TRANSITIONS.get(status, set()))
        if not allowed:
            return ScenarioResult(
                "payment_outcome",
                False,
                [],
                f"no transition from {status}",
            )
        new_status = rng.choice(allowed)
        new_refunded = money(refunded)
        processed_at = utcnow()
        if new_status == "refunded":
            new_refunded = money(amount)
        elif new_status == "partially_refunded":
            half = money(Decimal(amount) / 2)
            new_refunded = half if half > 0 and half < money(amount) else money("0.01")
        elif new_status in ("failed", "initiated", "authorized", "captured"):
            new_refunded = money(0)
        cur.execute(
            """
            UPDATE public.payments
            SET payment_status = %s,
                refunded_amount = %s,
                processed_at = %s
            WHERE payment_id = %s
            """,
            (new_status, new_refunded, processed_at, payment_id),
        )
    conn.commit()
    return ScenarioResult(
        scenario="payment_outcome",
        ok=True,
        operations=[{"table": "payments", "op": "u", "payment_id": payment_id}],
        detail=f"{status}->{new_status}",
    )


def order_cancellation(
    conn: psycopg.Connection, rng: random.Random
) -> ScenarioResult:
    with conn.cursor() as cur:
        row = _fetchone(
            cur,
            """
            SELECT order_id, order_status
            FROM public.orders
            WHERE order_status IN ('pending', 'confirmed', 'processing')
            ORDER BY random()
            LIMIT 1
            """,
        )
        if row is None:
            return ScenarioResult("order_cancellation", False, [], "no cancellable orders")
        order_id, status = row
        if "cancelled" not in ORDER_TRANSITIONS.get(status, set()):
            return ScenarioResult(
                "order_cancellation", False, [], f"invalid transition from {status}"
            )
        cur.execute(
            """
            UPDATE public.orders
            SET order_status = 'cancelled', cancelled_at = %s
            WHERE order_id = %s
            """,
            (utcnow(), order_id),
        )
    conn.commit()
    return ScenarioResult(
        scenario="order_cancellation",
        ok=True,
        operations=[{"table": "orders", "op": "u", "order_id": order_id}],
        detail=f"{status}->cancelled",
    )


def stock_adjustment(conn: psycopg.Connection, rng: random.Random) -> ScenarioResult:
    with conn.cursor() as cur:
        row = _fetchone(
            cur,
            """
            SELECT inventory_id, quantity_on_hand, quantity_reserved
            FROM public.inventory
            ORDER BY random()
            LIMIT 1
            """,
        )
        if row is None:
            return ScenarioResult("stock_adjustment", False, [], "no inventory")
        inventory_id, on_hand, reserved = row
        delta = rng.choice((-3, -1, 1, 2, 5))
        new_on_hand = max(int(reserved), int(on_hand) + delta)
        # quantity_available is a generated column (on_hand - reserved).
        cur.execute(
            """
            UPDATE public.inventory
            SET quantity_on_hand = %s
            WHERE inventory_id = %s
            """,
            (new_on_hand, inventory_id),
        )
    conn.commit()
    return ScenarioResult(
        scenario="stock_adjustment",
        ok=True,
        operations=[{"table": "inventory", "op": "u", "inventory_id": inventory_id}],
        detail=f"on_hand {on_hand}->{new_on_hand}",
    )


def controlled_delete(conn: psycopg.Connection, rng: random.Random) -> ScenarioResult:
    """Delete a disposable leaf payment created for CDC delete tests."""
    with conn.cursor() as cur:
        # Prefer payments marked via provider_reference prefix from this simulator.
        row = _fetchone(
            cur,
            """
            SELECT payment_id
            FROM public.payments
            WHERE provider_reference LIKE 'sim-del-%%'
            ORDER BY random()
            LIMIT 1
            """,
        )
        if row is None:
            order = _fetchone(
                cur,
                """
                SELECT order_id, currency
                FROM public.orders
                ORDER BY random()
                LIMIT 1
                """,
            )
            if order is None:
                return ScenarioResult("controlled_delete", False, [], "no orders")
            order_id, currency = order
            cur.execute(
                """
                INSERT INTO public.payments (
                  order_id, provider_reference, payment_method, payment_status,
                  amount, refunded_amount, currency
                ) VALUES (%s, %s, 'upi', 'failed', 1.00, 0, %s)
                RETURNING payment_id
                """,
                (order_id, f"sim-del-{uuid.uuid4().hex[:12]}", currency),
            )
            payment_id = cur.fetchone()[0]
            conn.commit()
            # Separate transaction for the delete so CDC sees insert then delete.
            with conn.cursor() as cur2:
                cur2.execute(
                    "DELETE FROM public.payments WHERE payment_id = %s",
                    (payment_id,),
                )
            conn.commit()
            return ScenarioResult(
                scenario="controlled_delete",
                ok=True,
                operations=[
                    {"table": "payments", "op": "c", "payment_id": payment_id},
                    {"table": "payments", "op": "d", "payment_id": payment_id},
                ],
                detail="insert_then_delete",
            )
        payment_id = row[0]
        cur.execute("DELETE FROM public.payments WHERE payment_id = %s", (payment_id,))
    conn.commit()
    return ScenarioResult(
        scenario="controlled_delete",
        ok=True,
        operations=[{"table": "payments", "op": "d", "payment_id": payment_id}],
    )


SCENARIO_FUNCS = {
    "customer_registration": customer_registration,
    "customer_profile_change": customer_profile_change,
    "product_price_change": product_price_change,
    "new_order": new_order,
    "payment_outcome": payment_outcome,
    "order_cancellation": order_cancellation,
    "stock_adjustment": stock_adjustment,
    "controlled_delete": controlled_delete,
}


def assert_valid_order_transition(old: str, new: str) -> None:
    allowed = ORDER_TRANSITIONS.get(old, set())
    if new not in allowed:
        raise ValueError(f"invalid order transition {old!r} -> {new!r}")
