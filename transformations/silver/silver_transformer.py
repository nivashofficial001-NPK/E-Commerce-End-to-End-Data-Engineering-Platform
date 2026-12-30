"""Bronze -> Silver transformation engine with cleaning, dedup, FK checks, and quarantine."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Set, Tuple

from config.settings import Settings
from ingestion.exceptions import TransformationError
from ingestion.load.db import DatabaseAdapter
from ingestion.logger import get_logger
from transformations.cleaning.cleaners import (
    clean_id,
    clean_order_status,
    clean_payment_type,
    clean_state,
    clean_str,
    clean_zip,
    compute_delivery_metrics,
    format_timestamp,
    parse_float,
    parse_int,
    parse_timestamp,
)


@dataclass
class SilverTransformStats:
    batch_id: str
    records_loaded: int = 0
    records_rejected: int = 0
    rejected_file: str | None = None
    per_table: Dict[str, Dict[str, int]] = field(default_factory=dict)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class _RejectionCollector:
    """Buffers rejected records, inserts them into audit.rejected_records, and exports JSONL."""

    def __init__(self, batch_id: str, rejected_dir: Path) -> None:
        self.batch_id = batch_id
        self.rejected_dir = rejected_dir
        self.entries: List[Dict[str, Any]] = []

    def reject(self, table_name: str, reason: str, raw_record: Dict[str, Any]) -> None:
        self.entries.append(
            {
                "batch_id": self.batch_id,
                "stage": "bronze_to_silver",
                "table_name": table_name,
                "rejection_reason": reason,
                "raw_record": raw_record,
                "rejected_at": _utc_now_iso(),
            }
        )

    def flush(self, db: DatabaseAdapter) -> str | None:
        if not self.entries:
            return None
        sql = (
            "INSERT INTO audit.rejected_records "
            "(batch_id, stage, table_name, rejection_reason, raw_record_json, rejected_at) "
            "VALUES (%s, %s, %s, %s, %s, %s)"
        )
        rows = [
            (
                e["batch_id"],
                e["stage"],
                e["table_name"],
                e["rejection_reason"],
                json.dumps(e["raw_record"], ensure_ascii=False),
                e["rejected_at"],
            )
            for e in self.entries
        ]
        db.executemany(sql, rows)

        self.rejected_dir.mkdir(parents=True, exist_ok=True)
        out_path = self.rejected_dir / f"{self.batch_id}_rejected.jsonl"
        with out_path.open("w", encoding="utf-8") as handle:
            for e in self.entries:
                handle.write(json.dumps(e, ensure_ascii=False) + "\n")
        return str(out_path)


def _upsert_sql(db: DatabaseAdapter, table: str, cols: List[str], pk_cols: List[str]) -> str:
    col_str = ", ".join(cols)
    ph_str = ", ".join(["%s"] * len(cols))
    pk_str = ", ".join(pk_cols)
    update_cols = [c for c in cols if c not in pk_cols]
    prefix = "EXCLUDED" if db.backend == "postgres" else "excluded"
    set_str = ", ".join(f"{c} = {prefix}.{c}" for c in update_cols)
    return (
        f"INSERT INTO {table} ({col_str}) VALUES ({ph_str}) "
        f"ON CONFLICT ({pk_str}) DO UPDATE SET {set_str}"
    )


def transform_bronze_to_silver(db: DatabaseAdapter, settings: Settings, batch_id: str) -> SilverTransformStats:
    """Transform all Bronze tables into cleaned, typed, deduplicated Silver tables."""
    logger = get_logger("etl.silver", log_dir=settings.log_dir, level=settings.log_level)
    stats = SilverTransformStats(batch_id=batch_id)
    collector = _RejectionCollector(batch_id, settings.rejected_dir)
    updated_at = _utc_now_iso()

    try:
        with db.transaction():
            # 1. Category Translation
            cat_map: Dict[str, str] = {}
            cat_rows = db.fetchall_dicts(
                "SELECT product_category_name, product_category_name_english FROM bronze.raw_category_translation ORDER BY _row_id"
            )
            cat_clean = []
            for r in cat_rows:
                pt = clean_str(r["product_category_name"], lowercase=True)
                en = clean_str(r["product_category_name_english"], lowercase=True)
                if not pt or not en:
                    collector.reject("silver.category_translation", "missing_category_name", r)
                    continue
                if pt in cat_map:
                    collector.reject("silver.category_translation", "duplicate_primary_key", r)
                    continue
                cat_map[pt] = en
                cat_clean.append((pt, en, batch_id, updated_at))
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.category_translation",
                    ["product_category_name", "product_category_name_english", "_batch_id", "_updated_at"],
                    ["product_category_name"],
                ),
                cat_clean,
            )
            stats.per_table["silver.category_translation"] = {"loaded": len(cat_clean)}

            # 2. Geolocation (aggregated by 5-digit zip prefix to avoid 1M-row explosion)
            geo_buckets: Dict[str, Dict[str, Any]] = {}
            geo_rows = db.fetchall_dicts(
                "SELECT geolocation_zip_code_prefix, geolocation_lat, geolocation_lng, geolocation_city, geolocation_state "
                "FROM bronze.raw_geolocation ORDER BY _row_id"
            )
            for r in geo_rows:
                z = clean_zip(r["geolocation_zip_code_prefix"])
                lat = parse_float(r["geolocation_lat"], min_value=-90.0, max_value=90.0)
                lng = parse_float(r["geolocation_lng"], min_value=-180.0, max_value=180.0)
                city = clean_str(r["geolocation_city"], lowercase=True)
                state = clean_state(r["geolocation_state"])
                if not z or lat is None or lng is None or not city or not state:
                    collector.reject("silver.geolocation", "invalid_geolocation_fields", r)
                    continue
                bucket = geo_buckets.setdefault(
                    z, {"lat_sum": 0.0, "lng_sum": 0.0, "count": 0, "city": city, "state": state}
                )
                bucket["lat_sum"] += lat
                bucket["lng_sum"] += lng
                bucket["count"] += 1
            geo_clean = [
                (
                    z,
                    round(b["lat_sum"] / b["count"], 6),
                    round(b["lng_sum"] / b["count"], 6),
                    b["city"],
                    b["state"],
                    b["count"],
                    batch_id,
                    updated_at,
                )
                for z, b in geo_buckets.items()
            ]
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.geolocation",
                    ["zip_code_prefix", "avg_latitude", "avg_longitude", "city", "state", "sample_count", "_batch_id", "_updated_at"],
                    ["zip_code_prefix"],
                ),
                geo_clean,
            )
            stats.per_table["silver.geolocation"] = {"loaded": len(geo_clean)}

            # 3. Customers
            seen_customers: Set[str] = set()
            cust_clean = []
            for r in db.fetchall_dicts(
                "SELECT customer_id, customer_unique_id, customer_zip_code_prefix, customer_city, customer_state "
                "FROM bronze.raw_customers ORDER BY _row_id"
            ):
                cid = clean_id(r["customer_id"])
                cuid = clean_id(r["customer_unique_id"])
                z = clean_zip(r["customer_zip_code_prefix"])
                city = clean_str(r["customer_city"], lowercase=True)
                state = clean_state(r["customer_state"])
                if not cid or not cuid or not z or not city or not state:
                    collector.reject("silver.customers", "missing_or_invalid_customer_field", r)
                    continue
                if cid in seen_customers:
                    collector.reject("silver.customers", "duplicate_customer_id", r)
                    continue
                seen_customers.add(cid)
                cust_clean.append((cid, cuid, z, city, state, batch_id, updated_at))
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.customers",
                    ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state", "_batch_id", "_updated_at"],
                    ["customer_id"],
                ),
                cust_clean,
            )
            stats.per_table["silver.customers"] = {"loaded": len(cust_clean)}

            # 4. Sellers
            seen_sellers: Set[str] = set()
            seller_clean = []
            for r in db.fetchall_dicts(
                "SELECT seller_id, seller_zip_code_prefix, seller_city, seller_state "
                "FROM bronze.raw_sellers ORDER BY _row_id"
            ):
                sid = clean_id(r["seller_id"])
                z = clean_zip(r["seller_zip_code_prefix"])
                city = clean_str(r["seller_city"], lowercase=True)
                state = clean_state(r["seller_state"])
                if not sid or not z or not city or not state:
                    collector.reject("silver.sellers", "missing_or_invalid_seller_field", r)
                    continue
                if sid in seen_sellers:
                    collector.reject("silver.sellers", "duplicate_seller_id", r)
                    continue
                seen_sellers.add(sid)
                seller_clean.append((sid, z, city, state, batch_id, updated_at))
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.sellers",
                    ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state", "_batch_id", "_updated_at"],
                    ["seller_id"],
                ),
                seller_clean,
            )
            stats.per_table["silver.sellers"] = {"loaded": len(seller_clean)}

            # 5. Products (handles Olist missing category_name -> 'unknown' + typo columns *_lenght)
            seen_products: Set[str] = set()
            prod_clean = []
            for r in db.fetchall_dicts(
                "SELECT product_id, product_category_name, product_name_lenght, product_description_lenght, "
                "product_photos_qty, product_weight_g, product_length_cm, product_height_cm, product_width_cm "
                "FROM bronze.raw_products ORDER BY _row_id"
            ):
                pid = clean_id(r["product_id"])
                if not pid:
                    collector.reject("silver.products", "missing_product_id", r)
                    continue
                if pid in seen_products:
                    collector.reject("silver.products", "duplicate_product_id", r)
                    continue
                seen_products.add(pid)
                cat_pt = clean_str(r["product_category_name"], lowercase=True, default="unknown") or "unknown"
                cat_en = cat_map.get(cat_pt, cat_pt if cat_pt == "unknown" else cat_pt)
                prod_clean.append(
                    (
                        pid,
                        cat_pt,
                        cat_en,
                        parse_int(r["product_name_lenght"], min_value=0),
                        parse_int(r["product_description_lenght"], min_value=0),
                        parse_int(r["product_photos_qty"], min_value=0),
                        parse_float(r["product_weight_g"], min_value=0.0),
                        parse_float(r["product_length_cm"], min_value=0.0),
                        parse_float(r["product_height_cm"], min_value=0.0),
                        parse_float(r["product_width_cm"], min_value=0.0),
                        batch_id,
                        updated_at,
                    )
                )
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.products",
                    [
                        "product_id",
                        "product_category_name",
                        "product_category_name_english",
                        "product_name_length",
                        "product_description_length",
                        "product_photos_qty",
                        "product_weight_g",
                        "product_length_cm",
                        "product_height_cm",
                        "product_width_cm",
                        "_batch_id",
                        "_updated_at",
                    ],
                    ["product_id"],
                ),
                prod_clean,
            )
            stats.per_table["silver.products"] = {"loaded": len(prod_clean)}

            # 6. Orders (checks FK -> silver.customers)
            seen_orders: Set[str] = set()
            order_clean = []
            for r in db.fetchall_dicts(
                "SELECT order_id, customer_id, order_status, order_purchase_timestamp, order_approved_at, "
                "order_delivered_carrier_date, order_delivered_customer_date, order_estimated_delivery_date "
                "FROM bronze.raw_orders ORDER BY _row_id"
            ):
                oid = clean_id(r["order_id"])
                cid = clean_id(r["customer_id"])
                status = clean_order_status(r["order_status"])
                purchase_dt = parse_timestamp(r["order_purchase_timestamp"])
                if not oid or not cid or not status or purchase_dt is None:
                    collector.reject("silver.orders", "missing_or_invalid_order_field", r)
                    continue
                if oid in seen_orders:
                    collector.reject("silver.orders", "duplicate_order_id", r)
                    continue
                if cid not in seen_customers:
                    collector.reject("silver.orders", "orphan_customer_id", r)
                    continue
                approved_dt = parse_timestamp(r["order_approved_at"])
                carrier_dt = parse_timestamp(r["order_delivered_carrier_date"])
                delivered_dt = parse_timestamp(r["order_delivered_customer_date"])
                estimated_dt = parse_timestamp(r["order_estimated_delivery_date"])
                deliv_days, is_late = compute_delivery_metrics(purchase_dt, delivered_dt, estimated_dt)
                late_val = (1 if is_late else 0) if db.backend == "sqlite" else is_late
                seen_orders.add(oid)
                order_clean.append(
                    (
                        oid,
                        cid,
                        status,
                        format_timestamp(purchase_dt),
                        format_timestamp(approved_dt),
                        format_timestamp(carrier_dt),
                        format_timestamp(delivered_dt),
                        format_timestamp(estimated_dt),
                        deliv_days,
                        late_val,
                        batch_id,
                        updated_at,
                    )
                )
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.orders",
                    [
                        "order_id",
                        "customer_id",
                        "order_status",
                        "order_purchase_timestamp",
                        "order_approved_at",
                        "order_delivered_carrier_date",
                        "order_delivered_customer_date",
                        "order_estimated_delivery_date",
                        "delivery_time_days",
                        "is_late_delivery",
                        "_batch_id",
                        "_updated_at",
                    ],
                    ["order_id"],
                ),
                order_clean,
            )
            stats.per_table["silver.orders"] = {"loaded": len(order_clean)}

            # 7. Order Items (checks FKs -> orders, products, sellers)
            seen_items: Set[Tuple[str, int]] = set()
            item_clean = []
            for r in db.fetchall_dicts(
                "SELECT order_id, order_item_id, product_id, seller_id, shipping_limit_date, price, freight_value "
                "FROM bronze.raw_order_items ORDER BY _row_id"
            ):
                oid = clean_id(r["order_id"])
                item_seq = parse_int(r["order_item_id"], min_value=1)
                pid = clean_id(r["product_id"])
                sid = clean_id(r["seller_id"])
                price = parse_float(r["price"], min_value=0.0)
                freight = parse_float(r["freight_value"], min_value=0.0)
                if not oid or item_seq is None or not pid or not sid or price is None or freight is None:
                    collector.reject("silver.order_items", "missing_or_invalid_item_field", r)
                    continue
                if oid not in seen_orders:
                    collector.reject("silver.order_items", "orphan_order_id", r)
                    continue
                if pid not in seen_products:
                    collector.reject("silver.order_items", "orphan_product_id", r)
                    continue
                if sid not in seen_sellers:
                    collector.reject("silver.order_items", "orphan_seller_id", r)
                    continue
                key = (oid, item_seq)
                if key in seen_items:
                    collector.reject("silver.order_items", "duplicate_order_item_pk", r)
                    continue
                seen_items.add(key)
                ship_dt = parse_timestamp(r["shipping_limit_date"])
                item_clean.append(
                    (
                        oid,
                        item_seq,
                        pid,
                        sid,
                        format_timestamp(ship_dt),
                        round(price, 2),
                        round(freight, 2),
                        round(price + freight, 2),
                        batch_id,
                        updated_at,
                    )
                )
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.order_items",
                    [
                        "order_id",
                        "order_item_id",
                        "product_id",
                        "seller_id",
                        "shipping_limit_date",
                        "price",
                        "freight_value",
                        "total_item_value",
                        "_batch_id",
                        "_updated_at",
                    ],
                    ["order_id", "order_item_id"],
                ),
                item_clean,
            )
            stats.per_table["silver.order_items"] = {"loaded": len(item_clean)}

            # 8. Payments (checks FK -> orders, non-negative value)
            seen_payments: Set[Tuple[str, int]] = set()
            pay_clean = []
            for r in db.fetchall_dicts(
                "SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value "
                "FROM bronze.raw_payments ORDER BY _row_id"
            ):
                oid = clean_id(r["order_id"])
                pseq = parse_int(r["payment_sequential"], min_value=1)
                ptype = clean_payment_type(r["payment_type"])
                inst = parse_int(r["payment_installments"], min_value=0)
                pval = parse_float(r["payment_value"], min_value=0.0)
                if not oid or pseq is None or not ptype or inst is None or pval is None:
                    collector.reject("silver.payments", "invalid_payment_value_or_field", r)
                    continue
                if oid not in seen_orders:
                    collector.reject("silver.payments", "orphan_order_id", r)
                    continue
                key = (oid, pseq)
                if key in seen_payments:
                    collector.reject("silver.payments", "duplicate_payment_pk", r)
                    continue
                seen_payments.add(key)
                pay_clean.append((oid, pseq, ptype, inst, round(pval, 2), batch_id, updated_at))
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.payments",
                    ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value", "_batch_id", "_updated_at"],
                    ["order_id", "payment_sequential"],
                ),
                pay_clean,
            )
            stats.per_table["silver.payments"] = {"loaded": len(pay_clean)}

            # 9. Reviews (score must be 1..5, FK -> orders)
            seen_reviews: Set[Tuple[str, str]] = set()
            rev_clean = []
            for r in db.fetchall_dicts(
                "SELECT review_id, order_id, review_score, review_comment_title, review_comment_message, "
                "review_creation_date, review_answer_timestamp FROM bronze.raw_reviews ORDER BY _row_id"
            ):
                rid = clean_id(r["review_id"])
                oid = clean_id(r["order_id"])
                score = parse_int(r["review_score"], min_value=1, max_value=5)
                if not rid or not oid or score is None:
                    collector.reject("silver.reviews", "invalid_review_score_or_key", r)
                    continue
                if oid not in seen_orders:
                    collector.reject("silver.reviews", "orphan_order_id", r)
                    continue
                key = (rid, oid)
                if key in seen_reviews:
                    collector.reject("silver.reviews", "duplicate_review_pk", r)
                    continue
                seen_reviews.add(key)
                rev_clean.append(
                    (
                        rid,
                        oid,
                        score,
                        clean_str(r["review_comment_title"]),
                        clean_str(r["review_comment_message"]),
                        format_timestamp(parse_timestamp(r["review_creation_date"])),
                        format_timestamp(parse_timestamp(r["review_answer_timestamp"])),
                        batch_id,
                        updated_at,
                    )
                )
            db.executemany(
                _upsert_sql(
                    db,
                    "silver.reviews",
                    [
                        "review_id",
                        "order_id",
                        "review_score",
                        "review_comment_title",
                        "review_comment_message",
                        "review_creation_date",
                        "review_answer_timestamp",
                        "_batch_id",
                        "_updated_at",
                    ],
                    ["review_id", "order_id"],
                ),
                rev_clean,
            )
            stats.per_table["silver.reviews"] = {"loaded": len(rev_clean)}

            # Persist rejected records (audit table + JSONL export)
            stats.rejected_file = collector.flush(db)

        stats.records_loaded = sum(v["loaded"] for v in stats.per_table.values())
        stats.records_rejected = len(collector.entries)
        logger.info(
            "Silver transformation complete | loaded=%d rejected=%d rejected_file=%s",
            stats.records_loaded,
            stats.records_rejected,
            stats.rejected_file,
        )
        return stats
    except Exception as exc:
        raise TransformationError(f"Silver transformation failed: {exc}") from exc
