"""Critical Silver/Gold quality and reconciliation checks (PROCESSING §15)."""

from __future__ import annotations

import logging
from dataclasses import asdict, dataclass, field
from typing import Any

from pyspark.sql import SparkSession

from processing.silver.current_state import fq_table
from processing.table_specs import SOURCE_TABLES

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CheckResult:
    check_id: str
    name: str
    severity: str  # critical | warning | informational
    passed: bool
    detail: str
    metric: int | float | None = None


@dataclass
class QualityReport:
    checks: list[CheckResult] = field(default_factory=list)

    @property
    def critical_failures(self) -> list[CheckResult]:
        return [c for c in self.checks if c.severity == "critical" and not c.passed]

    @property
    def passed(self) -> bool:
        return not self.critical_failures

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "critical_failure_count": len(self.critical_failures),
            "checks": [asdict(c) for c in self.checks],
        }


def _scalar(spark: SparkSession, sql: str) -> int:
    row = spark.sql(sql).collect()[0]
    return int(row[0] or 0)


def _table_exists(spark: SparkSession, fq: str) -> bool:
    try:
        spark.table(fq)
        return True
    except Exception:  # noqa: BLE001
        return False


def run_quality_suite(spark: SparkSession, catalog: str) -> QualityReport:
    """Run critical DQ / reconciliation checks. Critical failures block batch success."""
    report = QualityReport()
    checks: list[CheckResult] = []

    # --- Silver current-state ---
    for spec in SOURCE_TABLES.values():
        table = fq_table(catalog, "silver", spec.silver_table)
        if not _table_exists(spark, table):
            checks.append(
                CheckResult(
                    check_id="SP-000",
                    name=f"table_exists:{spec.silver_table}",
                    severity="critical",
                    passed=False,
                    detail=f"missing table {table}",
                )
            )
            continue

        null_keys = _scalar(
            spark, f"SELECT COUNT(*) FROM {table} WHERE {spec.business_key} IS NULL"
        )
        checks.append(
            CheckResult(
                check_id="SP-001",
                name=f"null_keys:{spec.silver_table}",
                severity="critical",
                passed=null_keys == 0,
                detail=f"{null_keys} null {spec.business_key}",
                metric=null_keys,
            )
        )

        dups = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT {spec.business_key}
              FROM {table}
              GROUP BY {spec.business_key}
              HAVING COUNT(*) > 1
            ) d
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-002",
                name=f"unique_keys:{spec.silver_table}",
                severity="critical",
                passed=dups == 0,
                detail=f"{dups} duplicate {spec.business_key} groups",
                metric=dups,
            )
        )

    orders = fq_table(catalog, "silver", "orders_current")
    if _table_exists(spark, orders):
        bad_totals = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM {orders}
            WHERE order_total <> (subtotal_amount + tax_amount + shipping_amount - discount_amount)
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-004",
                name="order_total_reconciles",
                severity="critical",
                passed=bad_totals == 0,
                detail=f"{bad_totals} orders with arithmetic mismatch",
                metric=bad_totals,
            )
        )

    order_items = fq_table(catalog, "silver", "order_items_current")
    if _table_exists(spark, order_items):
        bad_lines = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM {order_items}
            WHERE line_total <> ((quantity * unit_price) - discount_amount)
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-005",
                name="order_item_line_total",
                severity="critical",
                passed=bad_lines == 0,
                detail=f"{bad_lines} order_items with line_total mismatch",
                metric=bad_lines,
            )
        )

    payments = fq_table(catalog, "silver", "payments_current")
    if _table_exists(spark, payments):
        bad_pay = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM {payments}
            WHERE refunded_amount < 0
               OR refunded_amount > amount
               OR (
                 payment_status = 'refunded' AND refunded_amount <> amount
               )
               OR (
                 payment_status = 'partially_refunded'
                 AND (refunded_amount <= 0 OR refunded_amount >= amount)
               )
               OR (
                 payment_status NOT IN ('refunded', 'partially_refunded')
                 AND refunded_amount <> 0
               )
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-006",
                name="payment_refund_bounds",
                severity="critical",
                passed=bad_pay == 0,
                detail=f"{bad_pay} payments violating refund/status rules",
                metric=bad_pay,
            )
        )

    inventory = fq_table(catalog, "silver", "inventory_current")
    if _table_exists(spark, inventory):
        bad_inv = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM {inventory}
            WHERE quantity_on_hand < 0
               OR quantity_reserved < 0
               OR quantity_available < 0
               OR quantity_reserved > quantity_on_hand
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-007",
                name="inventory_bounds",
                severity="critical",
                passed=bad_inv == 0,
                detail=f"{bad_inv} inventory rows violating quantity bounds",
                metric=bad_inv,
            )
        )

    # --- SCD2 ---
    history = fq_table(catalog, "silver", "customer_history")
    if _table_exists(spark, history):
        multi_current = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT customer_id
              FROM {history}
              WHERE is_current = true
              GROUP BY customer_id
              HAVING COUNT(*) > 1
            ) x
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-011",
                name="scd2_one_current",
                severity="critical",
                passed=multi_current == 0,
                detail=f"{multi_current} customers with multiple current versions",
                metric=multi_current,
            )
        )

        bad_intervals = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM {history}
            WHERE valid_to IS NOT NULL AND valid_to <= valid_from
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-011b",
                name="scd2_interval_order",
                severity="critical",
                passed=bad_intervals == 0,
                detail=f"{bad_intervals} versions with valid_to <= valid_from",
                metric=bad_intervals,
            )
        )

        overlaps = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM {history} a
            JOIN {history} b
              ON a.customer_id = b.customer_id
             AND a.customer_version_key < b.customer_version_key
             AND a.valid_from < coalesce(b.valid_to, cast('9999-12-31' as timestamp))
             AND b.valid_from < coalesce(a.valid_to, cast('9999-12-31' as timestamp))
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-011c",
                name="scd2_no_overlap",
                severity="critical",
                passed=overlaps == 0,
                detail=f"{overlaps} overlapping SCD2 interval pairs",
                metric=overlaps,
            )
        )

        dup_keys = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT customer_version_key
              FROM {history}
              GROUP BY customer_version_key
              HAVING COUNT(*) > 1
            ) d
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-012",
                name="scd2_unique_version_key",
                severity="critical",
                passed=dup_keys == 0,
                detail=f"{dup_keys} duplicate customer_version_key values",
                metric=dup_keys,
            )
        )

    # --- Inventory movements ---
    movements = fq_table(catalog, "gold", "fact_inventory_movements")
    if _table_exists(spark, movements):
        dup_evt = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT event_id FROM {movements}
              GROUP BY event_id HAVING COUNT(*) > 1
            ) d
            """,
        )
        checks.append(
            CheckResult(
                check_id="GP-004",
                name="inventory_movement_identity",
                severity="critical",
                passed=dup_evt == 0,
                detail=f"{dup_evt} duplicate movement event_id groups",
                metric=dup_evt,
            )
        )

        bad_delta = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM {movements}
            WHERE event_type = 'UPDATE'
              AND previous_quantity_on_hand IS NOT NULL
              AND new_quantity_on_hand IS NOT NULL
              AND delta_quantity_on_hand
                  <> (new_quantity_on_hand - previous_quantity_on_hand)
            """,
        )
        checks.append(
            CheckResult(
                check_id="SP-013",
                name="inventory_movement_delta",
                severity="critical",
                passed=bad_delta == 0,
                detail=f"{bad_delta} UPDATE movements with incorrect on_hand delta",
                metric=bad_delta,
            )
        )

    # --- Gold facts ---
    fact_orders = fq_table(catalog, "gold", "fact_orders")
    if _table_exists(spark, fact_orders):
        dup_orders = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT order_id FROM {fact_orders}
              GROUP BY order_id HAVING COUNT(*) > 1
            ) d
            """,
        )
        checks.append(
            CheckResult(
                check_id="GP-001",
                name="fact_orders_grain",
                severity="critical",
                passed=dup_orders == 0,
                detail=f"{dup_orders} duplicate order_id in fact_orders",
                metric=dup_orders,
            )
        )

        if _table_exists(spark, orders):
            mismatch = _scalar(
                spark,
                f"""
                SELECT ABS(
                  (SELECT COUNT(*) FROM {fact_orders})
                  - (SELECT COUNT(*) FROM {orders})
                )
                """,
            )
            checks.append(
                CheckResult(
                    check_id="GP-001b",
                    name="fact_orders_vs_silver",
                    severity="critical",
                    passed=mismatch == 0,
                    detail=f"fact_orders vs orders_current cardinality delta={mismatch}",
                    metric=mismatch,
                )
            )

    fact_payments = fq_table(catalog, "gold", "fact_payments")
    if _table_exists(spark, fact_payments):
        dup_pay = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT payment_id FROM {fact_payments}
              GROUP BY payment_id HAVING COUNT(*) > 1
            ) d
            """,
        )
        checks.append(
            CheckResult(
                check_id="GP-001c",
                name="fact_payments_grain",
                severity="critical",
                passed=dup_pay == 0,
                detail=f"{dup_pay} duplicate payment_id in fact_payments",
                metric=dup_pay,
            )
        )

    daily = fq_table(catalog, "gold", "daily_sales")
    if _table_exists(spark, daily) and _table_exists(spark, fact_orders):
        # Recompute expected order_count and compare.
        bad_agg = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT
                business_date,
                currency,
                COUNT(*) AS expected_count
              FROM {fact_orders}
              WHERE is_deleted = false
              GROUP BY business_date, currency
            ) e
            FULL OUTER JOIN {daily} d
              ON e.business_date = d.business_date AND e.currency = d.currency
            WHERE coalesce(e.expected_count, 0) <> coalesce(d.order_count, 0)
            """,
        )
        checks.append(
            CheckResult(
                check_id="GP-005",
                name="daily_sales_reconcile",
                severity="critical",
                passed=bad_agg == 0,
                detail=f"{bad_agg} daily_sales groups not reconciling to fact_orders",
                metric=bad_agg,
            )
        )

    pay_perf = fq_table(catalog, "gold", "payment_performance")
    if _table_exists(spark, pay_perf) and _table_exists(spark, fact_payments):
        bad_pp = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (
              SELECT
                payment_date,
                payment_method,
                payment_status,
                currency,
                COUNT(*) AS expected_count
              FROM {fact_payments}
              WHERE is_deleted = false
              GROUP BY payment_date, payment_method, payment_status, currency
            ) e
            FULL OUTER JOIN {pay_perf} p
              ON e.payment_date = p.payment_date
             AND e.payment_method = p.payment_method
             AND e.payment_status = p.payment_status
             AND e.currency = p.currency
            WHERE coalesce(e.expected_count, 0) <> coalesce(p.payment_count, 0)
            """,
        )
        checks.append(
            CheckResult(
                check_id="GP-006",
                name="payment_performance_reconcile",
                severity="critical",
                passed=bad_pp == 0,
                detail=f"{bad_pp} payment_performance groups not reconciling",
                metric=bad_pp,
            )
        )

    report.checks = checks
    for c in report.critical_failures:
        logger.error(
            "quality_critical_failure id=%s name=%s detail=%s",
            c.check_id,
            c.name,
            c.detail,
        )
    logger.info(
        "quality_suite_complete passed=%s checks=%s failures=%s",
        report.passed,
        len(checks),
        len(report.critical_failures),
    )
    return report
