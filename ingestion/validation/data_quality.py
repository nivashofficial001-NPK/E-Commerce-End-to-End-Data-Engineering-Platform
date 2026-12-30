"""Automated Data Quality checks stored in `audit.data_quality_results`."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import List

from ingestion.load.db import DatabaseAdapter


@dataclass
class QualityCheckResult:
    layer: str
    table_name: str
    check_name: str
    status: str  # PASS | FAIL | WARN
    failed_count: int
    details: str


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


_DQ_CHECKS: List[tuple[str, str, str, str, str]] = [
    # (layer, table_name, check_name, sql_returning_failed_count, description)
    ("silver", "silver.customers", "not_null_customer_id",
     "SELECT COUNT(*) FROM silver.customers WHERE customer_id IS NULL OR TRIM(customer_id) = ''",
     "Customer IDs must not be null or blank"),
    ("silver", "silver.customers", "unique_customer_id",
     "SELECT COUNT(*) FROM (SELECT customer_id FROM silver.customers GROUP BY customer_id HAVING COUNT(*) > 1) t",
     "Customer IDs must be unique"),
    ("silver", "silver.orders", "unique_order_id",
     "SELECT COUNT(*) FROM (SELECT order_id FROM silver.orders GROUP BY order_id HAVING COUNT(*) > 1) t",
     "Order IDs must be unique"),
    ("silver", "silver.orders", "fk_orders_customers",
     "SELECT COUNT(*) FROM silver.orders o LEFT JOIN silver.customers c ON o.customer_id = c.customer_id WHERE c.customer_id IS NULL",
     "Every order must reference an existing customer"),
    ("silver", "silver.order_items", "fk_items_products",
     "SELECT COUNT(*) FROM silver.order_items oi LEFT JOIN silver.products p ON oi.product_id = p.product_id WHERE p.product_id IS NULL",
     "Every order item must reference an existing product"),
    ("silver", "silver.order_items", "non_negative_price",
     "SELECT COUNT(*) FROM silver.order_items WHERE price < 0 OR freight_value < 0",
     "Prices and freight values must be non-negative"),
    ("silver", "silver.payments", "valid_payment_value",
     "SELECT COUNT(*) FROM silver.payments WHERE payment_value < 0",
     "Payment values must be non-negative"),
    ("silver", "silver.reviews", "valid_review_score_range",
     "SELECT COUNT(*) FROM silver.reviews WHERE review_score < 1 OR review_score > 5",
     "Review scores must be between 1 and 5"),
    ("gold", "gold.dim_customers", "row_count_positive",
     "SELECT CASE WHEN COUNT(*) > 0 THEN 0 ELSE 1 END FROM gold.dim_customers",
     "dim_customers must not be empty"),
    ("gold", "gold.fact_orders", "unique_order_grain",
     "SELECT COUNT(*) FROM (SELECT order_id FROM gold.fact_orders GROUP BY order_id HAVING COUNT(*) > 1) t",
     "fact_orders grain must be strictly 1 row per order_id"),
    ("gold", "gold.fact_orders", "fk_fact_orders_date",
     "SELECT COUNT(*) FROM gold.fact_orders f LEFT JOIN gold.dim_date d ON f.purchase_date_key = d.date_key WHERE d.date_key IS NULL",
     "Every fact_orders row must map to dim_date"),
    ("gold", "gold.fact_order_items", "fk_fact_items_orders",
     "SELECT COUNT(*) FROM gold.fact_order_items fi LEFT JOIN gold.fact_orders fo ON fi.order_id = fo.order_id WHERE fo.order_id IS NULL",
     "Every fact_order_items row must map to fact_orders"),
    ("gold", "gold.fact_payments", "non_negative_payment",
     "SELECT COUNT(*) FROM gold.fact_payments WHERE payment_value < 0",
     "Gold payment values must be non-negative"),
    ("gold", "gold.fact_reviews", "valid_score_1_to_5",
     "SELECT COUNT(*) FROM gold.fact_reviews WHERE review_score NOT BETWEEN 1 AND 5",
     "Gold review scores must be in 1..5"),
]


def run_data_quality_checks(db: DatabaseAdapter, batch_id: str) -> List[QualityCheckResult]:
    """Execute automated Silver & Gold data quality checks and persist results in audit schema."""
    results: List[QualityCheckResult] = []
    checked_at = _utc_now_iso()

    for layer, table_name, check_name, sql, description in _DQ_CHECKS:
        row = db.fetchone(sql)
        failed_count = int(row[0]) if row else 1
        status = "PASS" if failed_count == 0 else "FAIL"
        results.append(
            QualityCheckResult(
                layer=layer,
                table_name=table_name,
                check_name=check_name,
                status=status,
                failed_count=failed_count,
                details=description,
            )
        )

    with db.transaction():
        db.executemany(
            "INSERT INTO audit.data_quality_results "
            "(batch_id, layer, table_name, check_name, status, failed_count, details, checked_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            [
                (batch_id, r.layer, r.table_name, r.check_name, r.status, r.failed_count, r.details, checked_at)
                for r in results
            ],
        )

    return results
