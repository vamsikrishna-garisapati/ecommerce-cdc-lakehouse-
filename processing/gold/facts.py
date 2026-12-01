"""Starter Gold facts: fact_orders and fact_payments (current-state grains)."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from processing.silver.current_state import ensure_namespace, fq_table

logger = logging.getLogger(__name__)


def ensure_gold_tables(spark: SparkSession, catalog: str) -> None:
    ensure_namespace(spark, catalog, "gold")

    fact_orders = fq_table(catalog, "gold", "fact_orders")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {fact_orders} (
            order_id bigint,
            customer_id bigint,
            customer_version_key string,
            business_date date,
            order_status string,
            currency string,
            subtotal_amount decimal(14,2),
            tax_amount decimal(14,2),
            shipping_amount decimal(14,2),
            discount_amount decimal(14,2),
            order_total decimal(14,2),
            ordered_at timestamp,
            updated_at timestamp,
            is_deleted boolean,
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )

    fact_payments = fq_table(catalog, "gold", "fact_payments")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {fact_payments} (
            payment_id bigint,
            order_id bigint,
            customer_id bigint,
            payment_method string,
            payment_status string,
            amount decimal(14,2),
            refunded_amount decimal(14,2),
            currency string,
            payment_date date,
            processed_at_source timestamp,
            is_deleted boolean,
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )
    logger.info("ensured_gold_tables fact_orders,fact_payments")


def refresh_fact_orders(spark: SparkSession, catalog: str) -> int:
    """Rebuild/merge fact_orders from silver.orders_current (idempotent by order_id)."""
    source = fq_table(catalog, "silver", "orders_current")
    target = fq_table(catalog, "gold", "fact_orders")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_fact_orders AS
        SELECT
          order_id,
          customer_id,
          CAST(NULL AS string) AS customer_version_key,
          CAST(date_format(ordered_at, 'yyyy-MM-dd') AS date) AS business_date,
          order_status,
          currency,
          subtotal_amount,
          tax_amount,
          shipping_amount,
          discount_amount,
          order_total,
          ordered_at,
          updated_at,
          is_deleted,
          current_timestamp() AS processed_at
        FROM {source}
        """
    )
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING stg_fact_orders AS s
        ON t.order_id = s.order_id
        WHEN MATCHED THEN UPDATE SET
          t.customer_id = s.customer_id,
          t.customer_version_key = s.customer_version_key,
          t.business_date = s.business_date,
          t.order_status = s.order_status,
          t.currency = s.currency,
          t.subtotal_amount = s.subtotal_amount,
          t.tax_amount = s.tax_amount,
          t.shipping_amount = s.shipping_amount,
          t.discount_amount = s.discount_amount,
          t.order_total = s.order_total,
          t.ordered_at = s.ordered_at,
          t.updated_at = s.updated_at,
          t.is_deleted = s.is_deleted,
          t.processed_at = s.processed_at
        WHEN NOT MATCHED THEN INSERT (
          order_id, customer_id, customer_version_key, business_date, order_status,
          currency, subtotal_amount, tax_amount, shipping_amount, discount_amount,
          order_total, ordered_at, updated_at, is_deleted, processed_at
        ) VALUES (
          s.order_id, s.customer_id, s.customer_version_key, s.business_date,
          s.order_status, s.currency, s.subtotal_amount, s.tax_amount,
          s.shipping_amount, s.discount_amount, s.order_total, s.ordered_at,
          s.updated_at, s.is_deleted, s.processed_at
        )
        """
    )
    count = spark.table(target).count()
    logger.info("refreshed_fact_orders rows=%s", count)
    return count


def refresh_fact_payments(spark: SparkSession, catalog: str) -> int:
    """Rebuild/merge fact_payments from silver.payments_current (+ order customer_id)."""
    payments = fq_table(catalog, "silver", "payments_current")
    orders = fq_table(catalog, "silver", "orders_current")
    target = fq_table(catalog, "gold", "fact_payments")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_fact_payments AS
        SELECT
          p.payment_id,
          p.order_id,
          o.customer_id,
          p.payment_method,
          p.payment_status,
          p.amount,
          p.refunded_amount,
          p.currency,
          CAST(
            date_format(coalesce(p.payment_processed_at, p.created_at), 'yyyy-MM-dd') AS date
          ) AS payment_date,
          p.payment_processed_at AS processed_at_source,
          p.is_deleted,
          current_timestamp() AS processed_at
        FROM {payments} p
        LEFT JOIN {orders} o ON p.order_id = o.order_id
        """
    )
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING stg_fact_payments AS s
        ON t.payment_id = s.payment_id
        WHEN MATCHED THEN UPDATE SET
          t.order_id = s.order_id,
          t.customer_id = s.customer_id,
          t.payment_method = s.payment_method,
          t.payment_status = s.payment_status,
          t.amount = s.amount,
          t.refunded_amount = s.refunded_amount,
          t.currency = s.currency,
          t.payment_date = s.payment_date,
          t.processed_at_source = s.processed_at_source,
          t.is_deleted = s.is_deleted,
          t.processed_at = s.processed_at
        WHEN NOT MATCHED THEN INSERT (
          payment_id, order_id, customer_id, payment_method, payment_status,
          amount, refunded_amount, currency, payment_date, processed_at_source,
          is_deleted, processed_at
        ) VALUES (
          s.payment_id, s.order_id, s.customer_id, s.payment_method,
          s.payment_status, s.amount, s.refunded_amount, s.currency,
          s.payment_date, s.processed_at_source, s.is_deleted, s.processed_at
        )
        """
    )
    count = spark.table(target).count()
    logger.info("refreshed_fact_payments rows=%s", count)
    return count
