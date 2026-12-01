"""Gold facts, dimensions, and aggregates derived from Silver."""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession

from processing.gold.inventory_movements import ensure_inventory_movements_table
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

    dim_customer = fq_table(catalog, "gold", "dim_customer")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {dim_customer} (
            customer_version_key string,
            customer_id bigint,
            name string,
            email string,
            city string,
            valid_from timestamp,
            valid_to timestamp,
            is_current boolean,
            is_deleted boolean,
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )

    dim_product = fq_table(catalog, "gold", "dim_product")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {dim_product} (
            product_id bigint,
            seller_id bigint,
            sku string,
            product_name string,
            category string,
            unit_price decimal(12,2),
            currency string,
            is_active boolean,
            is_deleted boolean,
            created_at timestamp,
            updated_at timestamp,
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )

    daily_sales = fq_table(catalog, "gold", "daily_sales")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {daily_sales} (
            business_date date,
            currency string,
            order_count bigint,
            delivered_order_count bigint,
            cancelled_order_count bigint,
            gross_order_value decimal(18,2),
            delivered_order_value decimal(18,2),
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )

    payment_performance = fq_table(catalog, "gold", "payment_performance")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {payment_performance} (
            payment_date date,
            payment_method string,
            payment_status string,
            currency string,
            payment_count bigint,
            payment_amount decimal(18,2),
            refunded_amount decimal(18,2),
            successful_payment_count bigint,
            failed_payment_count bigint,
            processed_at timestamp
        ) USING iceberg
        TBLPROPERTIES (
            'format-version'='2',
            'write.merge.mode'='merge-on-read'
        )
        """
    )

    ensure_inventory_movements_table(spark, catalog)
    logger.info(
        "ensured_gold_tables fact_orders,fact_payments,fact_inventory_movements,"
        "dim_customer,dim_product,daily_sales,payment_performance"
    )


def refresh_dim_customer(spark: SparkSession, catalog: str) -> int:
    source = fq_table(catalog, "silver", "customer_history")
    target = fq_table(catalog, "gold", "dim_customer")
    if not _table_exists(spark, source):
        logger.warning("customer_history missing; skipping dim_customer refresh")
        return 0
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_dim_customer AS
        SELECT
          customer_version_key,
          customer_id,
          name,
          email,
          city,
          valid_from,
          valid_to,
          is_current,
          is_deleted,
          current_timestamp() AS processed_at
        FROM {source}
        """
    )
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING stg_dim_customer AS s
        ON t.customer_version_key = s.customer_version_key
        WHEN MATCHED THEN UPDATE SET
          t.customer_id = s.customer_id,
          t.name = s.name,
          t.email = s.email,
          t.city = s.city,
          t.valid_from = s.valid_from,
          t.valid_to = s.valid_to,
          t.is_current = s.is_current,
          t.is_deleted = s.is_deleted,
          t.processed_at = s.processed_at
        WHEN NOT MATCHED THEN INSERT (
          customer_version_key, customer_id, name, email, city,
          valid_from, valid_to, is_current, is_deleted, processed_at
        ) VALUES (
          s.customer_version_key, s.customer_id, s.name, s.email, s.city,
          s.valid_from, s.valid_to, s.is_current, s.is_deleted, s.processed_at
        )
        """
    )
    count = spark.table(target).count()
    logger.info("refreshed_dim_customer rows=%s", count)
    return count


def refresh_dim_product(spark: SparkSession, catalog: str) -> int:
    source = fq_table(catalog, "silver", "products_current")
    target = fq_table(catalog, "gold", "dim_product")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_dim_product AS
        SELECT
          product_id,
          seller_id,
          sku,
          product_name,
          category,
          unit_price,
          currency,
          is_active,
          is_deleted,
          created_at,
          updated_at,
          current_timestamp() AS processed_at
        FROM {source}
        """
    )
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING stg_dim_product AS s
        ON t.product_id = s.product_id
        WHEN MATCHED THEN UPDATE SET
          t.seller_id = s.seller_id,
          t.sku = s.sku,
          t.product_name = s.product_name,
          t.category = s.category,
          t.unit_price = s.unit_price,
          t.currency = s.currency,
          t.is_active = s.is_active,
          t.is_deleted = s.is_deleted,
          t.created_at = s.created_at,
          t.updated_at = s.updated_at,
          t.processed_at = s.processed_at
        WHEN NOT MATCHED THEN INSERT (
          product_id, seller_id, sku, product_name, category, unit_price,
          currency, is_active, is_deleted, created_at, updated_at, processed_at
        ) VALUES (
          s.product_id, s.seller_id, s.sku, s.product_name, s.category,
          s.unit_price, s.currency, s.is_active, s.is_deleted, s.created_at,
          s.updated_at, s.processed_at
        )
        """
    )
    count = spark.table(target).count()
    logger.info("refreshed_dim_product rows=%s", count)
    return count


def refresh_fact_orders(spark: SparkSession, catalog: str) -> int:
    """Merge fact_orders from orders_current with SCD2 customer_version_key lookup."""
    source = fq_table(catalog, "silver", "orders_current")
    history = fq_table(catalog, "silver", "customer_history")
    target = fq_table(catalog, "gold", "fact_orders")

    if _table_exists(spark, history):
        spark.sql(
            f"""
            CREATE OR REPLACE TEMP VIEW stg_fact_orders AS
            SELECT
              o.order_id,
              o.customer_id,
              h.customer_version_key,
              CAST(date_format(o.ordered_at, 'yyyy-MM-dd') AS date) AS business_date,
              o.order_status,
              o.currency,
              o.subtotal_amount,
              o.tax_amount,
              o.shipping_amount,
              o.discount_amount,
              o.order_total,
              o.ordered_at,
              o.updated_at,
              o.is_deleted,
              current_timestamp() AS processed_at
            FROM {source} o
            LEFT JOIN {history} h
              ON o.customer_id = h.customer_id
             AND o.ordered_at >= h.valid_from
             AND (h.valid_to IS NULL OR o.ordered_at < h.valid_to)
            """
        )
    else:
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


def refresh_daily_sales(spark: SparkSession, catalog: str) -> int:
    """Full recompute of daily_sales from fact_orders (acceptable for local profiles)."""
    facts = fq_table(catalog, "gold", "fact_orders")
    target = fq_table(catalog, "gold", "daily_sales")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_daily_sales AS
        SELECT
          business_date,
          currency,
          COUNT(*) AS order_count,
          SUM(CASE WHEN order_status = 'delivered' THEN 1 ELSE 0 END) AS delivered_order_count,
          SUM(CASE WHEN order_status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_order_count,
          CAST(
            SUM(
              CASE
                WHEN order_status NOT IN ('cancelled', 'returned') THEN order_total
                ELSE 0
              END
            ) AS decimal(18,2)
          ) AS gross_order_value,
          CAST(
            SUM(
              CASE WHEN order_status = 'delivered' THEN order_total ELSE 0 END
            ) AS decimal(18,2)
          ) AS delivered_order_value,
          current_timestamp() AS processed_at
        FROM {facts}
        WHERE is_deleted = false
        GROUP BY business_date, currency
        """
    )
    # Replace semantics via MERGE + delete orphans for full rebuild simplicity.
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING stg_daily_sales AS s
        ON t.business_date = s.business_date AND t.currency = s.currency
        WHEN MATCHED THEN UPDATE SET
          t.order_count = s.order_count,
          t.delivered_order_count = s.delivered_order_count,
          t.cancelled_order_count = s.cancelled_order_count,
          t.gross_order_value = s.gross_order_value,
          t.delivered_order_value = s.delivered_order_value,
          t.processed_at = s.processed_at
        WHEN NOT MATCHED THEN INSERT (
          business_date, currency, order_count, delivered_order_count,
          cancelled_order_count, gross_order_value, delivered_order_value, processed_at
        ) VALUES (
          s.business_date, s.currency, s.order_count, s.delivered_order_count,
          s.cancelled_order_count, s.gross_order_value, s.delivered_order_value,
          s.processed_at
        )
        """
    )
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING (
          SELECT business_date, currency FROM {target} d
          WHERE NOT EXISTS (
            SELECT 1 FROM stg_daily_sales s
            WHERE s.business_date = d.business_date AND s.currency = d.currency
          )
        ) AS orphan
        ON t.business_date = orphan.business_date AND t.currency = orphan.currency
        WHEN MATCHED THEN DELETE
        """
    )
    count = spark.table(target).count()
    logger.info("refreshed_daily_sales rows=%s", count)
    return count


def refresh_payment_performance(spark: SparkSession, catalog: str) -> int:
    facts = fq_table(catalog, "gold", "fact_payments")
    target = fq_table(catalog, "gold", "payment_performance")
    spark.sql(
        f"""
        CREATE OR REPLACE TEMP VIEW stg_payment_performance AS
        SELECT
          payment_date,
          payment_method,
          payment_status,
          currency,
          COUNT(*) AS payment_count,
          CAST(SUM(amount) AS decimal(18,2)) AS payment_amount,
          CAST(SUM(refunded_amount) AS decimal(18,2)) AS refunded_amount,
          SUM(
            CASE
              WHEN payment_status IN ('captured', 'partially_refunded', 'refunded')
              THEN 1 ELSE 0
            END
          ) AS successful_payment_count,
          SUM(CASE WHEN payment_status = 'failed' THEN 1 ELSE 0 END) AS failed_payment_count,
          current_timestamp() AS processed_at
        FROM {facts}
        WHERE is_deleted = false
        GROUP BY payment_date, payment_method, payment_status, currency
        """
    )
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING stg_payment_performance AS s
        ON t.payment_date = s.payment_date
         AND t.payment_method = s.payment_method
         AND t.payment_status = s.payment_status
         AND t.currency = s.currency
        WHEN MATCHED THEN UPDATE SET
          t.payment_count = s.payment_count,
          t.payment_amount = s.payment_amount,
          t.refunded_amount = s.refunded_amount,
          t.successful_payment_count = s.successful_payment_count,
          t.failed_payment_count = s.failed_payment_count,
          t.processed_at = s.processed_at
        WHEN NOT MATCHED THEN INSERT (
          payment_date, payment_method, payment_status, currency, payment_count,
          payment_amount, refunded_amount, successful_payment_count,
          failed_payment_count, processed_at
        ) VALUES (
          s.payment_date, s.payment_method, s.payment_status, s.currency,
          s.payment_count, s.payment_amount, s.refunded_amount,
          s.successful_payment_count, s.failed_payment_count, s.processed_at
        )
        """
    )
    spark.sql(
        f"""
        MERGE INTO {target} AS t
        USING (
          SELECT payment_date, payment_method, payment_status, currency
          FROM {target} d
          WHERE NOT EXISTS (
            SELECT 1 FROM stg_payment_performance s
            WHERE s.payment_date = d.payment_date
              AND s.payment_method = d.payment_method
              AND s.payment_status = d.payment_status
              AND s.currency = d.currency
          )
        ) AS orphan
        ON t.payment_date = orphan.payment_date
         AND t.payment_method = orphan.payment_method
         AND t.payment_status = orphan.payment_status
         AND t.currency = orphan.currency
        WHEN MATCHED THEN DELETE
        """
    )
    count = spark.table(target).count()
    logger.info("refreshed_payment_performance rows=%s", count)
    return count


def _table_exists(spark: SparkSession, fq: str) -> bool:
    try:
        spark.table(fq)
        return True
    except Exception:  # noqa: BLE001
        return False
