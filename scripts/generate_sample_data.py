"""Generate realistic synthetic Olist-compatible e-commerce CSV datasets.

All generated files are strictly placed in `data/sample/` and clearly marked
as demonstration data via `SAMPLE_DATA_MANIFEST.json`. They preserve realistic
Brazilian e-commerce distributions and valid relational integrity across all
9 expected Olist CSV files so the platform runs offline without Kaggle access.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

BASE_DIR = Path(__file__).resolve().parent.parent

# Representative Brazilian cities, states, zip prefixes, and rough coordinates
BRAZIL_LOCATIONS: List[Tuple[str, str, str, float, float]] = [
    ("01310", "sao paulo", "SP", -23.5617, -46.6559),
    ("04547", "sao paulo", "SP", -23.5978, -46.6873),
    ("20040", "rio de janeiro", "RJ", -22.9068, -43.1729),
    ("22070", "rio de janeiro", "RJ", -22.9711, -43.1822),
    ("30130", "belo horizonte", "MG", -19.9208, -43.9378),
    ("40020", "salvador", "BA", -12.9714, -38.5014),
    ("60060", "fortaleza", "CE", -3.7319, -38.5267),
    ("70040", "brasilia", "DF", -15.7942, -47.8822),
    ("80010", "curitiba", "PR", -25.4284, -49.2733),
    ("90010", "porto alegre", "RS", -30.0346, -51.2177),
    ("50010", "recife", "PE", -8.0476, -34.8770),
    ("69005", "manaus", "AM", -3.1190, -60.0217),
    ("88010", "florianopolis", "SC", -27.5954, -48.5480),
    ("74005", "goiania", "GO", -16.6869, -49.2648),
    ("13010", "campinas", "SP", -22.9099, -47.0626),
]

CATEGORIES: List[Tuple[str, str, float, float]] = [
    ("cama_mesa_banho", "bed_bath_table", 45.0, 220.0),
    ("beleza_saude", "health_beauty", 30.0, 280.0),
    ("esporte_lazer", "sports_leisure", 40.0, 350.0),
    ("informatica_acessorios", "computers_accessories", 55.0, 480.0),
    ("moveis_decoracao", "furniture_decor", 60.0, 520.0),
    ("utilidades_domesticas", "housewares", 25.0, 260.0),
    ("relogios_presentes", "watches_gifts", 80.0, 650.0),
    ("telefonia", "telephony", 35.0, 420.0),
    ("automotivo", "auto", 40.0, 390.0),
    ("brinquedos", "toys", 28.0, 240.0),
    ("eletronicos", "electronics", 50.0, 720.0),
    ("livros_interesse_geral", "books_general_interest", 18.0, 120.0),
]

REVIEW_TITLES_POS = ["Excelente!", "Otimo produto", "Recomendo", "Muito bom", "Chegou rapido"]
REVIEW_TITLES_NEG = ["Atrasou", "Nao gostei", "Produto com defeito", "Esperava mais"]
REVIEW_MSGS_POS = [
    "Produto chegou antes do prazo e em perfeitas condicoes.",
    "Otima qualidade, recomendo a loja.",
    "Tudo conforme anunciado, muito satisfeito.",
]
REVIEW_MSGS_NEG = [
    "Entrega atrasou mais que o previsto.",
    "Qualidade abaixo do esperado.",
    "Precisei entrar em contato com o suporte.",
]


def _make_id(prefix: str, idx: int, seed: int) -> str:
    """Create deterministic 32-char hex IDs matching Olist's ID format."""
    return hashlib.md5(f"{seed}-{prefix}-{idx}".encode("utf-8")).hexdigest()


def _fmt_ts(dt: datetime | None) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S") if dt is not None else ""


def _write_csv(path: Path, fieldnames: List[str], rows: List[Dict[str, object]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def generate_sample_dataset(
    output_dir: Path | None = None,
    num_orders: int = 1200,
    num_customers: int = 900,
    num_products: int = 220,
    num_sellers: int = 60,
    seed: int = 42,
    inject_quality_issues: bool = True,
) -> Dict[str, object]:
    """Generate all 9 synthetic CSVs and return a generation manifest."""
    if num_orders < 1 or num_customers < 1 or num_products < 1 or num_sellers < 1:
        raise ValueError("Entity counts must be positive integers.")

    rng = random.Random(seed)
    target_dir = Path(output_dir) if output_dir else (BASE_DIR / "data" / "sample")
    target_dir.mkdir(parents=True, exist_ok=True)

    # 1. Category translation
    cat_rows = [
        {"product_category_name": pt, "product_category_name_english": en}
        for pt, en, _, _ in CATEGORIES
    ]

    # 2. Geolocation (multiple samples per zip prefix like Olist)
    geo_rows: List[Dict[str, object]] = []
    for zip_prefix, city, state, lat, lng in BRAZIL_LOCATIONS:
        for _ in range(8):
            geo_rows.append(
                {
                    "geolocation_zip_code_prefix": zip_prefix,
                    "geolocation_lat": round(lat + rng.uniform(-0.04, 0.04), 6),
                    "geolocation_lng": round(lng + rng.uniform(-0.04, 0.04), 6),
                    "geolocation_city": city,
                    "geolocation_state": state,
                }
            )

    # 3. Sellers
    seller_ids: List[str] = []
    seller_rows: List[Dict[str, object]] = []
    for i in range(num_sellers):
        sid = _make_id("seller", i, seed)
        seller_ids.append(sid)
        zip_prefix, city, state, _, _ = rng.choice(BRAZIL_LOCATIONS)
        seller_rows.append(
            {
                "seller_id": sid,
                "seller_zip_code_prefix": zip_prefix,
                "seller_city": city,
                "seller_state": state,
            }
        )

    # 4. Products (preserve Olist's historic typo column names: *_lenght)
    product_meta: Dict[str, Tuple[float, float]] = {}
    product_rows: List[Dict[str, object]] = []
    for i in range(num_products):
        pid = _make_id("product", i, seed)
        pt, _en, p_min, p_max = rng.choice(CATEGORIES)
        product_meta[pid] = (p_min, p_max)
        category_val = pt
        if inject_quality_issues and i % 37 == 0:
            category_val = ""  # Mirrors real Olist missing category rows
        product_rows.append(
            {
                "product_id": pid,
                "product_category_name": category_val,
                "product_name_lenght": rng.randint(25, 65),
                "product_description_lenght": rng.randint(150, 1400),
                "product_photos_qty": rng.randint(1, 6),
                "product_weight_g": rng.randint(150, 12000),
                "product_length_cm": rng.randint(12, 80),
                "product_height_cm": rng.randint(4, 50),
                "product_width_cm": rng.randint(10, 60),
            }
        )
    product_ids = list(product_meta.keys())

    # 5. Customers (some customer_unique_id repeat across multiple customer_id values)
    unique_customer_pool = [_make_id("cust_uniq", i, seed) for i in range(int(num_customers * 0.82))]
    customer_ids: List[str] = []
    customer_rows: List[Dict[str, object]] = []
    for i in range(num_customers):
        cid = _make_id("customer", i, seed)
        customer_ids.append(cid)
        cuid = unique_customer_pool[i] if i < len(unique_customer_pool) else rng.choice(unique_customer_pool)
        zip_prefix, city, state, _, _ = rng.choice(BRAZIL_LOCATIONS)
        customer_rows.append(
            {
                "customer_id": cid,
                "customer_unique_id": cuid,
                "customer_zip_code_prefix": zip_prefix,
                "customer_city": city,
                "customer_state": state,
            }
        )

    # 6. Orders, Order Items, Payments, Reviews
    start_date = datetime(2024, 1, 1, 8, 0, 0)
    date_span_days = 360

    statuses = (
        ["delivered"] * 84
        + ["shipped"] * 5
        + ["processing"] * 3
        + ["invoiced"] * 2
        + ["canceled"] * 3
        + ["unavailable"] * 2
        + ["approved"] * 1
    )
    payment_types = (
        ["credit_card"] * 72
        + ["boleto"] * 19
        + ["voucher"] * 6
        + ["debit_card"] * 3
    )

    order_rows: List[Dict[str, object]] = []
    item_rows: List[Dict[str, object]] = []
    payment_rows: List[Dict[str, object]] = []
    review_rows: List[Dict[str, object]] = []

    for i in range(num_orders):
        oid = _make_id("order", i, seed)
        cid = customer_ids[i] if i < len(customer_ids) else rng.choice(customer_ids)
        status = rng.choice(statuses)

        purchase_dt = start_date + timedelta(
            days=rng.randint(0, date_span_days),
            seconds=rng.randint(0, 86399),
        )
        approved_dt = None
        carrier_dt = None
        delivered_dt = None
        estimated_dt = purchase_dt + timedelta(days=rng.randint(10, 28))

        if status not in {"created"}:
            approved_dt = purchase_dt + timedelta(hours=rng.randint(1, 36))
        if status in {"shipped", "delivered"}:
            carrier_dt = approved_dt + timedelta(days=rng.randint(1, 4))
        if status == "delivered":
            # ~10% late deliveries for meaningful delivery analytics
            if rng.random() < 0.10:
                delivered_dt = estimated_dt + timedelta(days=rng.randint(1, 9))
            else:
                delivered_dt = carrier_dt + timedelta(days=rng.randint(2, 11))

        order_rows.append(
            {
                "order_id": oid,
                "customer_id": cid,
                "order_status": status,
                "order_purchase_timestamp": _fmt_ts(purchase_dt),
                "order_approved_at": _fmt_ts(approved_dt),
                "order_delivered_carrier_date": _fmt_ts(carrier_dt),
                "order_delivered_customer_date": _fmt_ts(delivered_dt),
                "order_estimated_delivery_date": _fmt_ts(estimated_dt),
            }
        )

        # Items (canceled/unavailable orders may still have 0-1 items; normal orders 1-4)
        n_items = rng.choices([1, 2, 3, 4], weights=[70, 18, 8, 4])[0]
        order_total = 0.0
        for item_seq in range(1, n_items + 1):
            pid = rng.choice(product_ids)
            sid = rng.choice(seller_ids)
            p_min, p_max = product_meta[pid]
            price = round(rng.uniform(p_min, p_max), 2)
            freight = round(rng.uniform(11.0, 48.0), 2)
            order_total += price + freight
            shipping_limit = (approved_dt or purchase_dt) + timedelta(days=rng.randint(4, 10))
            item_rows.append(
                {
                    "order_id": oid,
                    "order_item_id": item_seq,
                    "product_id": pid,
                    "seller_id": sid,
                    "shipping_limit_date": _fmt_ts(shipping_limit),
                    "price": f"{price:.2f}",
                    "freight_value": f"{freight:.2f}",
                }
            )

        # Payments (mostly 1 method; ~10% split payment with voucher + credit_card)
        order_total = round(order_total, 2)
        if rng.random() < 0.10 and order_total > 40:
            voucher_amt = round(rng.uniform(10.0, min(50.0, order_total * 0.4)), 2)
            rest_amt = round(order_total - voucher_amt, 2)
            payment_rows.append(
                {
                    "order_id": oid,
                    "payment_sequential": 1,
                    "payment_type": "voucher",
                    "payment_installments": 1,
                    "payment_value": f"{voucher_amt:.2f}",
                }
            )
            payment_rows.append(
                {
                    "order_id": oid,
                    "payment_sequential": 2,
                    "payment_type": "credit_card",
                    "payment_installments": rng.randint(1, 10),
                    "payment_value": f"{rest_amt:.2f}",
                }
            )
        else:
            p_type = rng.choice(payment_types)
            installments = rng.choices([1, 2, 3, 4, 6, 8, 10, 12], weights=[40, 14, 12, 8, 8, 6, 7, 5])[0]
            if p_type in {"boleto", "debit_card", "voucher"}:
                installments = 1
            payment_rows.append(
                {
                    "order_id": oid,
                    "payment_sequential": 1,
                    "payment_type": p_type,
                    "payment_installments": installments,
                    "payment_value": f"{order_total:.2f}",
                }
            )

        # Reviews (~90% of orders get a review)
        if rng.random() < 0.90:
            late = delivered_dt is not None and delivered_dt > estimated_dt
            if status in {"canceled", "unavailable"} or late:
                score = rng.choices([1, 2, 3, 4, 5], weights=[42, 22, 18, 12, 6])[0]
            else:
                score = rng.choices([1, 2, 3, 4, 5], weights=[5, 4, 10, 23, 58])[0]

            has_comment = rng.random() < 0.45
            title = ""
            message = ""
            if has_comment:
                if score >= 4:
                    title = rng.choice(REVIEW_TITLES_POS)
                    message = rng.choice(REVIEW_MSGS_POS)
                else:
                    title = rng.choice(REVIEW_TITLES_NEG)
                    message = rng.choice(REVIEW_MSGS_NEG)

            base_rev_dt = delivered_dt or estimated_dt
            rev_created = base_rev_dt + timedelta(days=rng.randint(1, 5))
            rev_answered = rev_created + timedelta(hours=rng.randint(6, 96))
            review_rows.append(
                {
                    "review_id": _make_id("review", i, seed),
                    "order_id": oid,
                    "review_score": score,
                    "review_comment_title": title,
                    "review_comment_message": message,
                    "review_creation_date": _fmt_ts(rev_created),
                    "review_answer_timestamp": _fmt_ts(rev_answered),
                }
            )

    # Optionally inject a tiny, realistic batch of data quality issues to exercise
    # deduplication, cleaning, and quarantine/rejected-record tracking.
    injected_issues_count = 0
    if inject_quality_issues and customer_rows and order_rows and payment_rows and item_rows:
        # 1. Duplicate customer row (same customer_id)
        customer_rows.append(dict(customer_rows[0]))
        injected_issues_count += 1
        # 2. Invalid payment value (negative)
        payment_rows.append(
            {
                "order_id": order_rows[0]["order_id"],
                "payment_sequential": 99,
                "payment_type": "credit_card",
                "payment_installments": 1,
                "payment_value": "-25.00",
            }
        )
        injected_issues_count += 1
        # 3. Orphan order referencing nonexistent customer_id
        order_rows.append(
            {
                "order_id": _make_id("bad_order", 1, seed),
                "customer_id": "00000000000000000000000000000000",
                "order_status": "delivered",
                "order_purchase_timestamp": _fmt_ts(start_date),
                "order_approved_at": _fmt_ts(start_date + timedelta(hours=2)),
                "order_delivered_carrier_date": _fmt_ts(start_date + timedelta(days=2)),
                "order_delivered_customer_date": _fmt_ts(start_date + timedelta(days=5)),
                "order_estimated_delivery_date": _fmt_ts(start_date + timedelta(days=10)),
            }
        )
        injected_issues_count += 1
        # 4. Invalid order item referencing nonexistent product_id
        item_rows.append(
            {
                "order_id": order_rows[1]["order_id"],
                "order_item_id": 99,
                "product_id": "ffffffffffffffffffffffffffffffff",
                "seller_id": seller_ids[0],
                "shipping_limit_date": _fmt_ts(start_date + timedelta(days=7)),
                "price": "10.00",
                "freight_value": "5.00",
            }
        )
        injected_issues_count += 1
        # 5. Out-of-range review score
        review_rows.append(
            {
                "review_id": _make_id("bad_review", 1, seed),
                "order_id": order_rows[2]["order_id"],
                "review_score": 9,
                "review_comment_title": "Invalid score test",
                "review_comment_message": "Out of range score 9.",
                "review_creation_date": _fmt_ts(start_date + timedelta(days=6)),
                "review_answer_timestamp": _fmt_ts(start_date + timedelta(days=7)),
            }
        )
        injected_issues_count += 1
        # 6. Exact duplicate order row
        order_rows.append(dict(order_rows[0]))
        injected_issues_count += 1

    counts = {
        "olist_customers_dataset.csv": _write_csv(
            target_dir / "olist_customers_dataset.csv",
            ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
            customer_rows,
        ),
        "olist_orders_dataset.csv": _write_csv(
            target_dir / "olist_orders_dataset.csv",
            [
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp",
                "order_approved_at",
                "order_delivered_carrier_date",
                "order_delivered_customer_date",
                "order_estimated_delivery_date",
            ],
            order_rows,
        ),
        "olist_order_items_dataset.csv": _write_csv(
            target_dir / "olist_order_items_dataset.csv",
            ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"],
            item_rows,
        ),
        "olist_order_payments_dataset.csv": _write_csv(
            target_dir / "olist_order_payments_dataset.csv",
            ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
            payment_rows,
        ),
        "olist_order_reviews_dataset.csv": _write_csv(
            target_dir / "olist_order_reviews_dataset.csv",
            [
                "review_id",
                "order_id",
                "review_score",
                "review_comment_title",
                "review_comment_message",
                "review_creation_date",
                "review_answer_timestamp",
            ],
            review_rows,
        ),
        "olist_products_dataset.csv": _write_csv(
            target_dir / "olist_products_dataset.csv",
            [
                "product_id",
                "product_category_name",
                "product_name_lenght",
                "product_description_lenght",
                "product_photos_qty",
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm",
            ],
            product_rows,
        ),
        "olist_sellers_dataset.csv": _write_csv(
            target_dir / "olist_sellers_dataset.csv",
            ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
            seller_rows,
        ),
        "olist_geolocation_dataset.csv": _write_csv(
            target_dir / "olist_geolocation_dataset.csv",
            [
                "geolocation_zip_code_prefix",
                "geolocation_lat",
                "geolocation_lng",
                "geolocation_city",
                "geolocation_state",
            ],
            geo_rows,
        ),
        "product_category_name_translation.csv": _write_csv(
            target_dir / "product_category_name_translation.csv",
            ["product_category_name", "product_category_name_english"],
            cat_rows,
        ),
    }

    manifest = {
        "dataset_type": "SYNTHETIC_DEMONSTRATION_DATA",
        "is_synthetic": True,
        "warning": "Generated locally for testing/demo purposes. NOT official Kaggle Olist data.",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        "seed": seed,
        "injected_quality_issues": injected_issues_count,
        "file_row_counts": counts,
        "total_rows": sum(counts.values()),
    }
    (target_dir / "SAMPLE_DATA_MANIFEST.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic Olist-compatible demo CSV files.")
    parser.add_argument("--output-dir", type=Path, default=BASE_DIR / "data" / "sample")
    parser.add_argument("--orders", type=int, default=1200)
    parser.add_argument("--customers", type=int, default=900)
    parser.add_argument("--products", type=int, default=220)
    parser.add_argument("--sellers", type=int, default=60)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--clean", action="store_true", help="Do not inject synthetic data quality issues.")
    args = parser.parse_args()

    manifest = generate_sample_dataset(
        output_dir=args.output_dir,
        num_orders=args.orders,
        num_customers=args.customers,
        num_products=args.products,
        num_sellers=args.sellers,
        seed=args.seed,
        inject_quality_issues=not args.clean,
    )
    print(f"Generated SYNTHETIC demo dataset at: {args.output_dir}")
    print(f"Total rows: {manifest['total_rows']} | Injected quality issues: {manifest['injected_quality_issues']}")
    for filename, count in manifest["file_row_counts"].items():
        print(f"  - {filename}: {count} rows")


if __name__ == "__main__":
    main()
