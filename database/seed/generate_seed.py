"""Deterministic Faker seed loader for PostgreSQL source tables."""

from __future__ import annotations

import argparse
import json
import random
import sys
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from faker import Faker

from database import __version__ as generator_version
from database.db import REPO_ROOT, connect_app
from database.seed.profiles import SeedProfile, get_profile
from database.seed.validation import validate_seed

CATEGORIES = (
    "Electronics",
    "Home",
    "Fashion",
    "Grocery",
    "Sports",
    "Beauty",
    "Books",
    "Toys",
)

ORDER_STATUSES = (
    "pending",
    "confirmed",
    "processing",
    "shipped",
    "delivered",
    "cancelled",
    "returned",
)

PAYMENT_METHODS = ("upi", "card", "net_banking", "wallet", "cash_on_delivery")


def money(value: float | Decimal) -> Decimal:
    return Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def utcnow() -> datetime:
    return datetime.now(tz=UTC)


def truncate_tables(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            TRUNCATE TABLE
                public.payments,
                public.order_items,
                public.orders,
                public.inventory,
                public.products,
                public.sellers,
                public.customers
            RESTART IDENTITY CASCADE
            """
        )


def copy_rows(conn, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
    if not rows:
        return
    cols = ", ".join(columns)
    with conn.cursor() as cur:
        with cur.copy(f"COPY public.{table} ({cols}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)


def _city_state(fake: Faker) -> tuple[str, str]:
    city = fake.city()
    state = getattr(fake, "state", lambda: "Karnataka")()
    return city, state


def generate_customers(fake: Faker, rng: random.Random, profile: SeedProfile) -> list[tuple]:
    rows: list[tuple] = []
    used_emails: set[str] = set()
    base = utcnow() - timedelta(days=365)
    for i in range(profile.customers):
        email = f"customer.{i:05d}@example.test"
        while email in used_emails:
            email = f"customer.{i:05d}.{rng.randint(1, 9999)}@example.test"
        used_emails.add(email)
        city, state = _city_state(fake)
        created = base + timedelta(minutes=i)
        rows.append(
            (
                fake.name(),
                email,
                city,
                state,
                "IN",
                rng.random() > 0.05,
                created,
                created,
            )
        )
    return rows


def generate_sellers(fake: Faker, rng: random.Random, profile: SeedProfile) -> list[tuple]:
    rows: list[tuple] = []
    base = utcnow() - timedelta(days=400)
    for i in range(profile.sellers):
        email = f"seller.{i:04d}@example.test"
        city, state = _city_state(fake)
        created = base + timedelta(hours=i)
        rows.append(
            (
                f"{fake.company()} Mart",
                email,
                city,
                state,
                "IN",
                True,
                created,
                created,
            )
        )
    return rows


def generate_products(
    fake: Faker, rng: random.Random, profile: SeedProfile, seller_ids: list[int]
) -> list[tuple]:
    rows: list[tuple] = []
    base = utcnow() - timedelta(days=300)
    for i in range(profile.products):
        seller_id = seller_ids[i % len(seller_ids)]
        created = base + timedelta(minutes=i * 3)
        price = money(rng.uniform(49.0, 4999.0))
        rows.append(
            (
                seller_id,
                f"SKU-{i:06d}",
                f"{fake.word().title()} {CATEGORIES[i % len(CATEGORIES)]} {i}",
                CATEGORIES[i % len(CATEGORIES)],
                price,
                "INR",
                True,
                created,
                created,
            )
        )
    return rows


def generate_inventory(
    rng: random.Random, profile: SeedProfile, product_ids: list[int]
) -> list[tuple]:
    rows: list[tuple] = []
    created = utcnow() - timedelta(days=30)
    for product_id in product_ids:
        for warehouse_code in profile.warehouse_codes[: profile.inventory_per_product]:
            on_hand = rng.randint(10, 500)
            reserved = rng.randint(0, min(20, on_hand))
            rows.append(
                (
                    product_id,
                    warehouse_code,
                    on_hand,
                    reserved,
                    rng.randint(5, 25),
                    created,
                    created,
                )
            )
    return rows


def generate_orders_and_dependents(
    fake: Faker,
    rng: random.Random,
    profile: SeedProfile,
    customer_ids: list[int],
    product_catalog: list[tuple[int, Decimal]],
) -> tuple[list[tuple], list[tuple], list[tuple]]:
    orders: list[tuple] = []
    order_items: list[tuple] = []
    payments: list[tuple] = []

    base = utcnow() - timedelta(days=180)
    product_ids = [p[0] for p in product_catalog]
    price_by_product = dict(product_catalog)

    for order_idx in range(profile.orders):
        customer_id = customer_ids[rng.randrange(len(customer_ids))]
        ordered_at = base + timedelta(minutes=order_idx * 7)
        status = ORDER_STATUSES[rng.randrange(len(ORDER_STATUSES))]
        cancelled_at = ordered_at + timedelta(hours=rng.randint(1, 48)) if status == "cancelled" else None

        item_count = max(1, int(rng.gauss(profile.avg_items_per_order, 0.6)))
        item_count = min(item_count, min(5, len(product_ids)))
        chosen_products = rng.sample(product_ids, k=item_count)

        subtotal = Decimal("0.00")
        pending_items: list[tuple] = []
        for product_id in chosen_products:
            quantity = rng.randint(1, 4)
            unit_price = price_by_product[product_id]
            max_discount = money(quantity * unit_price)
            discount = money(0) if rng.random() > 0.25 else money(rng.uniform(0, float(max_discount) * 0.2))
            if discount > max_discount:
                discount = max_discount
            line_gross = money(quantity * unit_price - discount)
            subtotal += line_gross
            pending_items.append((product_id, quantity, unit_price, discount, ordered_at))

        tax = money(subtotal * Decimal("0.18"))
        shipping = money(0 if subtotal >= Decimal("999") else rng.choice([49, 79, 99]))
        discount_amount = money(0)
        if rng.random() < 0.15 and subtotal > Decimal("100"):
            discount_amount = money(min(subtotal * Decimal("0.1"), Decimal("200")))
        order_total = money(subtotal + tax + shipping - discount_amount)

        # Temporary placeholder order_id index; real IDs come from RETURNING after insert.
        orders.append(
            (
                customer_id,
                status,
                "INR",
                subtotal,
                tax,
                shipping,
                discount_amount,
                order_total,
                ordered_at,
                cancelled_at,
                ordered_at,
                ordered_at,
                pending_items,  # attached for later expansion; stripped before COPY
            )
        )

    return orders, order_items, payments


def materialize_order_dependents(
    rng: random.Random,
    profile: SeedProfile,
    order_rows_with_items: list[tuple],
    order_ids: list[int],
) -> tuple[list[tuple], list[tuple]]:
    order_items: list[tuple] = []
    payments: list[tuple] = []

    for order_id, order_row in zip(order_ids, order_rows_with_items, strict=True):
        (
            _customer_id,
            status,
            currency,
            _subtotal,
            _tax,
            _shipping,
            _discount,
            order_total,
            ordered_at,
            _cancelled_at,
            _created_at,
            _updated_at,
            pending_items,
        ) = order_row

        for product_id, quantity, unit_price, discount, item_created in pending_items:
            order_items.append(
                (
                    order_id,
                    product_id,
                    quantity,
                    unit_price,
                    discount,
                    item_created,
                    item_created,
                )
            )

        payment_count = 1
        if rng.random() < (profile.avg_payments_per_order - 1.0):
            payment_count = 2

        remaining = order_total if order_total > 0 else money(1)
        for pay_idx in range(payment_count):
            method = PAYMENT_METHODS[rng.randrange(len(PAYMENT_METHODS))]
            if pay_idx == payment_count - 1:
                amount = remaining if remaining > 0 else money(1)
            else:
                amount = money(max(Decimal("1.00"), remaining * Decimal("0.4")))
                remaining = money(remaining - amount)

            if status == "cancelled":
                payment_status = rng.choice(["failed", "initiated"])
                refunded = money(0)
                processed_at = None if payment_status == "initiated" else ordered_at + timedelta(minutes=20)
            elif status == "returned":
                payment_status = "refunded"
                refunded = amount
                processed_at = ordered_at + timedelta(days=2)
            elif status in {"pending"}:
                payment_status = rng.choice(["initiated", "authorized"])
                refunded = money(0)
                processed_at = None if payment_status == "initiated" else ordered_at + timedelta(minutes=5)
            else:
                payment_status = "captured"
                refunded = money(0)
                processed_at = ordered_at + timedelta(minutes=10)
                if rng.random() < 0.03:
                    payment_status = "partially_refunded"
                    refunded = money(min(amount * Decimal("0.3"), amount - Decimal("0.01")))

            payments.append(
                (
                    order_id,
                    f"PAY-{order_id:08d}-{pay_idx + 1}",
                    method,
                    payment_status,
                    amount,
                    refunded,
                    currency,
                    processed_at,
                    ordered_at,
                    ordered_at,
                )
            )

    # Top up payments toward the profile floor when averages undershoot.
    while len(payments) < profile.payments_min and order_ids:
        order_id = order_ids[len(payments) % len(order_ids)]
        pay_idx = len(payments) + 1
        payments.append(
            (
                order_id,
                f"PAY-EXTRA-{pay_idx:08d}",
                "upi",
                "failed",
                money(1),
                money(0),
                "INR",
                utcnow(),
                utcnow(),
                utcnow(),
            )
        )

    return order_items, payments


def insert_orders_returning_ids(conn, order_rows_with_items: list[tuple]) -> list[int]:
    order_ids: list[int] = []
    insert_sql = """
        INSERT INTO public.orders (
            customer_id, order_status, currency,
            subtotal_amount, tax_amount, shipping_amount, discount_amount, order_total,
            ordered_at, cancelled_at, created_at, updated_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        ) RETURNING order_id
    """
    with conn.cursor() as cur:
        for row in order_rows_with_items:
            payload = row[:-1]  # drop pending_items
            cur.execute(insert_sql, payload)
            order_ids.append(int(cur.fetchone()[0]))
    return order_ids


def fetch_ids(conn, table: str, id_col: str) -> list[int]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {id_col} FROM public.{table} ORDER BY {id_col}")
        return [int(r[0]) for r in cur.fetchall()]


def fetch_product_catalog(conn) -> list[tuple[int, Decimal]]:
    with conn.cursor() as cur:
        cur.execute("SELECT product_id, unit_price FROM public.products ORDER BY product_id")
        return [(int(r[0]), Decimal(r[1])) for r in cur.fetchall()]


def write_report(report: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")


def run_seed(
    *,
    profile_name: str,
    seed: int,
    truncate: bool,
    report_path: Path | None,
) -> dict[str, Any]:
    profile = get_profile(profile_name)
    fake = Faker("en_IN")
    Faker.seed(seed)
    fake.seed_instance(seed)
    rng = random.Random(seed)

    started = utcnow()
    with connect_app() as conn:
        with conn.transaction():
            if truncate:
                truncate_tables(conn)

            customers = generate_customers(fake, rng, profile)
            copy_rows(
                conn,
                "customers",
                [
                    "name",
                    "email",
                    "city",
                    "state",
                    "country_code",
                    "is_active",
                    "created_at",
                    "updated_at",
                ],
                customers,
            )

            sellers = generate_sellers(fake, rng, profile)
            copy_rows(
                conn,
                "sellers",
                [
                    "seller_name",
                    "seller_email",
                    "city",
                    "state",
                    "country_code",
                    "is_active",
                    "created_at",
                    "updated_at",
                ],
                sellers,
            )
            seller_ids = fetch_ids(conn, "sellers", "seller_id")

            products = generate_products(fake, rng, profile, seller_ids)
            copy_rows(
                conn,
                "products",
                [
                    "seller_id",
                    "sku",
                    "product_name",
                    "category",
                    "unit_price",
                    "currency",
                    "is_active",
                    "created_at",
                    "updated_at",
                ],
                products,
            )
            product_ids = fetch_ids(conn, "products", "product_id")
            catalog = fetch_product_catalog(conn)

            inventory = generate_inventory(rng, profile, product_ids)
            copy_rows(
                conn,
                "inventory",
                [
                    "product_id",
                    "warehouse_code",
                    "quantity_on_hand",
                    "quantity_reserved",
                    "reorder_level",
                    "created_at",
                    "updated_at",
                ],
                inventory,
            )

            customer_ids = fetch_ids(conn, "customers", "customer_id")
            order_rows_with_items, _, _ = generate_orders_and_dependents(
                fake, rng, profile, customer_ids, catalog
            )
            order_ids = insert_orders_returning_ids(conn, order_rows_with_items)
            order_items, payments = materialize_order_dependents(
                rng, profile, order_rows_with_items, order_ids
            )

            # Ensure order_items floor by adding extra lines on early orders when needed.
            while len(order_items) < profile.order_items_min:
                order_id = order_ids[len(order_items) % len(order_ids)]
                existing = {item[1] for item in order_items if item[0] == order_id}
                candidates = [pid for pid in product_ids if pid not in existing]
                if not candidates:
                    break
                product_id = candidates[0]
                unit_price = dict(catalog)[product_id]
                order_items.append(
                    (
                        order_id,
                        product_id,
                        1,
                        unit_price,
                        money(0),
                        utcnow(),
                        utcnow(),
                    )
                )

            copy_rows(
                conn,
                "order_items",
                [
                    "order_id",
                    "product_id",
                    "quantity",
                    "unit_price",
                    "discount_amount",
                    "created_at",
                    "updated_at",
                ],
                order_items,
            )
            copy_rows(
                conn,
                "payments",
                [
                    "order_id",
                    "provider_reference",
                    "payment_method",
                    "payment_status",
                    "amount",
                    "refunded_amount",
                    "currency",
                    "processed_at",
                    "created_at",
                    "updated_at",
                ],
                payments,
            )

        validation = validate_seed(conn)

    ended = utcnow()
    report = {
        "generator_version": generator_version,
        "profile": profile.name,
        "profile_targets": asdict(profile),
        "random_seed": seed,
        "started_at": started.isoformat(),
        "ended_at": ended.isoformat(),
        "duration_seconds": (ended - started).total_seconds(),
        "truncated": truncate,
        "outcome": "success" if validation["ok"] else "validation_failed",
        "row_counts": validation["row_counts"],
        "orphan_foreign_keys": validation["orphan_foreign_keys"],
        "inventory_replica_identity": validation["inventory_replica_identity"],
    }

    destination = report_path or (
        REPO_ROOT / "reports" / f"seed-report-{profile.name}-{seed}.json"
    )
    write_report(report, destination)
    report["report_path"] = str(destination)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Load deterministic Faker seed data")
    parser.add_argument(
        "--profile",
        default="smoke",
        choices=sorted(["smoke", "baseline"]),
        help="Dataset profile (default: smoke)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministic random seed (default: 42)",
    )
    parser.add_argument(
        "--truncate",
        action="store_true",
        help="Truncate source tables before loading (safe re-seed)",
    )
    parser.add_argument(
        "--report",
        type=Path,
        default=None,
        help="Optional path for the JSON seed report",
    )
    args = parser.parse_args(argv)

    try:
        report = run_seed(
            profile_name=args.profile,
            seed=args.seed,
            truncate=args.truncate,
            report_path=args.report,
        )
    except Exception as exc:  # noqa: BLE001 - CLI boundary
        print(f"Seed failed: {exc}", file=sys.stderr)
        return 1

    print(json.dumps(report, indent=2, default=str))
    if report["outcome"] != "success":
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
