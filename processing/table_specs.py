"""Source → Silver/Gold table contracts used by the processor."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class SourceTableSpec:
    source_table: str
    business_key: str
    business_columns: tuple[str, ...]
    silver_table: str
    # Decimal columns as (name, precision, scale)
    decimal_columns: tuple[tuple[str, int, int], ...] = ()
    # Integer-like columns stored as Spark Long / Int
    long_columns: tuple[str, ...] = ()
    int_columns: tuple[str, ...] = ()
    bool_columns: tuple[str, ...] = ()
    timestamp_columns: tuple[str, ...] = ()
    string_columns: tuple[str, ...] = ()


TECHNICAL_COLUMNS: tuple[str, ...] = (
    "is_deleted",
    "last_event_id",
    "last_source_lsn",
    "last_source_timestamp",
    "last_topic",
    "last_partition",
    "last_offset",
    "processed_at",
)

SOURCE_TABLES: dict[str, SourceTableSpec] = {
    "customers": SourceTableSpec(
        source_table="customers",
        business_key="customer_id",
        business_columns=(
            "customer_id",
            "name",
            "email",
            "city",
            "state",
            "country_code",
            "is_active",
            "created_at",
            "updated_at",
        ),
        silver_table="customers_current",
        long_columns=("customer_id",),
        bool_columns=("is_active",),
        timestamp_columns=("created_at", "updated_at"),
        string_columns=("name", "email", "city", "state", "country_code"),
    ),
    "sellers": SourceTableSpec(
        source_table="sellers",
        business_key="seller_id",
        business_columns=(
            "seller_id",
            "seller_name",
            "seller_email",
            "city",
            "state",
            "country_code",
            "is_active",
            "created_at",
            "updated_at",
        ),
        silver_table="sellers_current",
        long_columns=("seller_id",),
        bool_columns=("is_active",),
        timestamp_columns=("created_at", "updated_at"),
        string_columns=(
            "seller_name",
            "seller_email",
            "city",
            "state",
            "country_code",
        ),
    ),
    "products": SourceTableSpec(
        source_table="products",
        business_key="product_id",
        business_columns=(
            "product_id",
            "seller_id",
            "sku",
            "product_name",
            "category",
            "unit_price",
            "currency",
            "is_active",
            "created_at",
            "updated_at",
        ),
        silver_table="products_current",
        long_columns=("product_id", "seller_id"),
        decimal_columns=(("unit_price", 12, 2),),
        bool_columns=("is_active",),
        timestamp_columns=("created_at", "updated_at"),
        string_columns=("sku", "product_name", "category", "currency"),
    ),
    "orders": SourceTableSpec(
        source_table="orders",
        business_key="order_id",
        business_columns=(
            "order_id",
            "customer_id",
            "order_status",
            "currency",
            "subtotal_amount",
            "tax_amount",
            "shipping_amount",
            "discount_amount",
            "order_total",
            "ordered_at",
            "cancelled_at",
            "created_at",
            "updated_at",
        ),
        silver_table="orders_current",
        long_columns=("order_id", "customer_id"),
        decimal_columns=(
            ("subtotal_amount", 14, 2),
            ("tax_amount", 14, 2),
            ("shipping_amount", 14, 2),
            ("discount_amount", 14, 2),
            ("order_total", 14, 2),
        ),
        timestamp_columns=("ordered_at", "cancelled_at", "created_at", "updated_at"),
        string_columns=("order_status", "currency"),
    ),
    "order_items": SourceTableSpec(
        source_table="order_items",
        business_key="order_item_id",
        business_columns=(
            "order_item_id",
            "order_id",
            "product_id",
            "quantity",
            "unit_price",
            "discount_amount",
            "line_total",
            "created_at",
            "updated_at",
        ),
        silver_table="order_items_current",
        long_columns=("order_item_id", "order_id", "product_id"),
        int_columns=("quantity",),
        decimal_columns=(
            ("unit_price", 12, 2),
            ("discount_amount", 12, 2),
            ("line_total", 14, 2),
        ),
        timestamp_columns=("created_at", "updated_at"),
    ),
    "payments": SourceTableSpec(
        source_table="payments",
        business_key="payment_id",
        business_columns=(
            "payment_id",
            "order_id",
            "provider_reference",
            "payment_method",
            "payment_status",
            "amount",
            "refunded_amount",
            "currency",
            # Source Debezium field `processed_at` is aliased to avoid colliding
            # with Silver technical metadata column `processed_at`.
            "payment_processed_at",
            "created_at",
            "updated_at",
        ),
        silver_table="payments_current",
        long_columns=("payment_id", "order_id"),
        decimal_columns=(
            ("amount", 14, 2),
            ("refunded_amount", 14, 2),
        ),
        timestamp_columns=("payment_processed_at", "created_at", "updated_at"),
        string_columns=(
            "provider_reference",
            "payment_method",
            "payment_status",
            "currency",
        ),
    ),
    "inventory": SourceTableSpec(
        source_table="inventory",
        business_key="inventory_id",
        business_columns=(
            "inventory_id",
            "product_id",
            "warehouse_code",
            "quantity_on_hand",
            "quantity_reserved",
            "quantity_available",
            "reorder_level",
            "created_at",
            "updated_at",
        ),
        silver_table="inventory_current",
        long_columns=("inventory_id", "product_id"),
        int_columns=(
            "quantity_on_hand",
            "quantity_reserved",
            "quantity_available",
            "reorder_level",
        ),
        timestamp_columns=("created_at", "updated_at"),
        string_columns=("warehouse_code",),
    ),
}

ALLOWED_OPS = frozenset({"r", "c", "u", "d", "tombstone"})
APPLY_OPS = frozenset({"r", "c", "u", "d"})

# Silver column → Debezium after/before field (only when names differ).
SILVER_TO_SOURCE_FIELD: dict[str, dict[str, str]] = {
    "payments": {"payment_processed_at": "processed_at"},
}


def source_field_name(source_table: str, silver_column: str) -> str:
    """Map a Silver business column back to the Debezium image field name."""
    return SILVER_TO_SOURCE_FIELD.get(source_table, {}).get(silver_column, silver_column)
