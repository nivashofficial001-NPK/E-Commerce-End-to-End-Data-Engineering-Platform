"""Silver -> Gold Star Schema builder (fallback when dbt CLI is unavailable).

In Docker/Airflow with dbt installed, dbt models under `dbt_project/` build
the Gold schema directly from Silver. This Python module executes the exact
same Star Schema logic idempotently so offline environments still build and
verify the complete Gold warehouse.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Dict, List, Set

from config.settings import Settings
from ingestion.exceptions import TransformationError
from ingestion.load.db import DatabaseAdapter
from ingestion.logger import get_logger

_MONTH_NAMES = [
    "", "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
]
_DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def _date_key(iso_str: str | None) -> int | None:
    if not iso_str:
        return None
    d_part = str(iso_str)[:10]
    try:
        dt = datetime.strptime(d_part, "%Y-%m-%d").date()
        return dt.year * 10000 + dt.month * 100 + dt.day
    except ValueError:
        return None


def _build_dim_date_rows(dates: Set[date], is_sqlite: bool) -> List[tuple]:
    if not dates:
        return []
    min_d = min(dates) - timedelta(days=7)
    max_d = max(dates) + timedelta(days=7)
    rows = []
    cur = min_d
    while cur <= max_d:
        dk = cur.year * 10000 + cur.month * 100 + cur.day
        dow = cur.isoweekday()  # 1=Mon .. 7=Sun
        is_weekend = (1 if dow >= 6 else 0) if is_sqlite else (dow >= 6)
        quarter = (cur.month - 1) // 3 + 1
        rows.append(
            (
                dk,
                cur.isoformat(),
                cur.year,
                quarter,
                cur.month,
                _MONTH_NAMES[cur.month],
                f"{cur.year:04d}-{cur.month:02d}",
                cur.day,
                dow,
                _DAY_NAMES[dow - 1],
                is_weekend,
            )
        )
        cur += timedelta(days=1)
    return rows


def build_gold_star_schema(db: DatabaseAdapter, settings: Settings) -> Dict[str, int]:
    """Rebuild/refresh all Gold dimension and fact tables idempotently inside a transaction."""
    logger = get_logger("etl.gold", log_dir=settings.log_dir, level=settings.log_level)
    is_sqlite = db.backend == "sqlite"
    counts: Dict[str, int] = {}

    try:
        with db.transaction():
            # Clear facts first (respecting FK order on Postgres), then dimensions
            for tbl in (
                "gold.fact_reviews",
                "gold.fact_payments",
                "gold.fact_order_items",
                "gold.fact_orders",
                "gold.dim_customers",
                "gold.dim_products",
                "gold.dim_sellers",
                "gold.dim_geolocation",
                "gold.dim_date",
            ):
                db.execute(f"DELETE FROM {tbl}")

            # 1. dim_geolocation
            geo_rows = db.fetchall(
                "SELECT zip_code_prefix, city, state, avg_latitude, avg_longitude, sample_count "
                "FROM silver.geolocation"
            )
            db.executemany(
                "INSERT INTO gold.dim_geolocation (zip_code_prefix, city, state, latitude, longitude, sample_count) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                geo_rows,
            )
            counts["gold.dim_geolocation"] = len(geo_rows)

            # 2. dim_date (covering all order purchase dates and review dates)
            date_set: Set[date] = set()
            for (ts,) in db.fetchall("SELECT order_purchase_timestamp FROM silver.orders"):
                if ts:
                    date_set.add(datetime.strptime(str(ts)[:10], "%Y-%m-%d").date())
            for (ts,) in db.fetchall("SELECT review_creation_date FROM silver.reviews WHERE review_creation_date IS NOT NULL"):
                if ts:
                    date_set.add(datetime.strptime(str(ts)[:10], "%Y-%m-%d").date())
            dim_date_rows = _build_dim_date_rows(date_set, is_sqlite=is_sqlite)
            db.executemany(
                "INSERT INTO gold.dim_date "
                "(date_key, full_date, year, quarter, month, month_name, year_month, day, day_of_week, day_name, is_weekend) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                dim_date_rows,
            )
            counts["gold.dim_date"] = len(dim_date_rows)

            # 3. dim_customers (enrich with unique customer order count & repeat flag)
            order_counts_by_unique: Dict[str, int] = {}
            for cuid, cnt in db.fetchall(
                "SELECT c.customer_unique_id, COUNT(o.order_id) "
                "FROM silver.customers c LEFT JOIN silver.orders o ON c.customer_id = o.customer_id "
                "GROUP BY c.customer_unique_id"
            ):
                order_counts_by_unique[cuid] = int(cnt)

            cust_rows = []
            for r in db.fetchall(
                "SELECT customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state "
                "FROM silver.customers"
            ):
                total_ord = order_counts_by_unique.get(r[1], 0)
                is_rep = (1 if total_ord > 1 else 0) if is_sqlite else (total_ord > 1)
                cust_rows.append((r[0], r[1], r[2], r[3], r[4], total_ord, is_rep))
            db.executemany(
                "INSERT INTO gold.dim_customers "
                "(customer_id, customer_unique_id, zip_code_prefix, city, state, total_orders, is_repeat_customer) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                cust_rows,
            )
            counts["gold.dim_customers"] = len(cust_rows)

            # 4. dim_products
            prod_rows = []
            for r in db.fetchall(
                "SELECT product_id, product_category_name, product_category_name_english, "
                "product_weight_g, product_length_cm, product_height_cm, product_width_cm, product_photos_qty "
                "FROM silver.products"
            ):
                vol = None
                if r[4] is not None and r[5] is not None and r[6] is not None:
                    vol = round(float(r[4]) * float(r[5]) * float(r[6]), 2)
                prod_rows.append((r[0], r[1], r[2], r[3], r[4], r[5], r[6], vol, r[7]))
            db.executemany(
                "INSERT INTO gold.dim_products "
                "(product_id, category_name_pt, category_name_en, product_weight_g, "
                "product_length_cm, product_height_cm, product_width_cm, product_volume_cm3, product_photos_qty) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                prod_rows,
            )
            counts["gold.dim_products"] = len(prod_rows)

            # 5. dim_sellers
            seller_rows = db.fetchall(
                "SELECT seller_id, seller_zip_code_prefix, seller_city, seller_state FROM silver.sellers"
            )
            db.executemany(
                "INSERT INTO gold.dim_sellers (seller_id, zip_code_prefix, city, state) VALUES (%s, %s, %s, %s)",
                seller_rows,
            )
            counts["gold.dim_sellers"] = len(seller_rows)

            # Pre-aggregate items and payments per order (preserves 1 row per order grain)
            item_aggs: Dict[str, tuple[int, float, float, float]] = {}
            for oid, cnt, rev, fr, tot in db.fetchall(
                "SELECT order_id, COUNT(*), COALESCE(SUM(price), 0), COALESCE(SUM(freight_value), 0), "
                "COALESCE(SUM(total_item_value), 0) FROM silver.order_items GROUP BY order_id"
            ):
                item_aggs[oid] = (int(cnt), round(float(rev), 2), round(float(fr), 2), round(float(tot), 2))

            pay_aggs: Dict[str, float] = {}
            for oid, ptot in db.fetchall(
                "SELECT order_id, COALESCE(SUM(payment_value), 0) FROM silver.payments GROUP BY order_id"
            ):
                pay_aggs[oid] = round(float(ptot), 2)

            # 6. fact_orders (grain: 1 row per order_id)
            order_meta: Dict[str, tuple[str, int]] = {}
            fact_order_rows = []
            for r in db.fetchall(
                "SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, "
                "order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date, "
                "delivery_time_days, is_late_delivery FROM silver.orders"
            ):
                oid, cid, status, p_ts = r[0], r[1], r[2], r[3]
                dk = _date_key(p_ts)
                order_meta[oid] = (cid, dk)
                cnt, rev, fr, tot = item_aggs.get(oid, (0, 0.0, 0.0, 0.0))
                ptot = pay_aggs.get(oid, 0.0)
                is_deliv = (1 if status == "delivered" else 0) if is_sqlite else (status == "delivered")
                is_late_flag = (1 if r[9] else 0) if is_sqlite else bool(r[9])
                fact_order_rows.append(
                    (
                        oid, cid, dk, status, p_ts, r[4], r[5], r[6], r[7],
                        cnt, rev, fr, tot, ptot, r[8], is_deliv, is_late_flag,
                    )
                )
            db.executemany(
                "INSERT INTO gold.fact_orders ("
                "order_id, customer_id, purchase_date_key, order_status, order_purchase_timestamp, "
                "order_approved_at, order_delivered_carrier_date, order_delivered_customer_date, "
                "order_estimated_delivery_date, item_count, items_revenue, freight_total, order_total_value, "
                "payment_total, delivery_time_days, is_delivered, is_late_delivery"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                fact_order_rows,
            )
            counts["gold.fact_orders"] = len(fact_order_rows)

            # 7. fact_order_items (grain: 1 row per order_id, order_item_id)
            fact_oi_rows = []
            for r in db.fetchall(
                "SELECT order_id, order_item_id, product_id, seller_id, price, freight_value, total_item_value "
                "FROM silver.order_items"
            ):
                cid, dk = order_meta[r[0]]
                fact_oi_rows.append((r[0], r[1], r[2], r[3], cid, dk, r[4], r[5], r[6]))
            db.executemany(
                "INSERT INTO gold.fact_order_items ("
                "order_id, order_item_id, product_id, seller_id, customer_id, purchase_date_key, "
                "price, freight_value, total_item_value"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                fact_oi_rows,
            )
            counts["gold.fact_order_items"] = len(fact_oi_rows)

            # 8. fact_payments (grain: 1 row per order_id, payment_sequential)
            fact_pay_rows = []
            for r in db.fetchall(
                "SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value "
                "FROM silver.payments"
            ):
                cid, dk = order_meta[r[0]]
                fact_pay_rows.append((r[0], r[1], cid, dk, r[2], r[3], r[4]))
            db.executemany(
                "INSERT INTO gold.fact_payments ("
                "order_id, payment_sequential, customer_id, purchase_date_key, "
                "payment_type, payment_installments, payment_value"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s)",
                fact_pay_rows,
            )
            counts["gold.fact_payments"] = len(fact_pay_rows)

            # 9. fact_reviews (grain: 1 row per review_id, order_id)
            fact_rev_rows = []
            for r in db.fetchall(
                "SELECT review_id, order_id, review_score, review_comment_title, review_comment_message, "
                "review_creation_date, review_answer_timestamp FROM silver.reviews"
            ):
                cid, _ = order_meta[r[1]]
                rdk = _date_key(r[5])
                has_comment = bool((r[3] and str(r[3]).strip()) or (r[4] and str(r[4]).strip()))
                hc_val = (1 if has_comment else 0) if is_sqlite else has_comment
                fact_rev_rows.append((r[0], r[1], cid, rdk, r[2], hc_val, r[5], r[6]))
            db.executemany(
                "INSERT INTO gold.fact_reviews ("
                "review_id, order_id, customer_id, review_date_key, review_score, has_comment, "
                "review_creation_date, review_answer_timestamp"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                fact_rev_rows,
            )
            counts["gold.fact_reviews"] = len(fact_rev_rows)

        logger.info("Gold Star Schema build complete: %s", counts)
        return counts
    except Exception as exc:
        raise TransformationError(f"Gold layer build failed: {exc}") from exc
