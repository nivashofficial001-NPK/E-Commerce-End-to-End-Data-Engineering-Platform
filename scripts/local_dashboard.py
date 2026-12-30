"""Lightweight local web UI for the E-Commerce Data Engineering Platform.

Uses Python standard library (`http.server` + `sqlite3`) with zero extra dependencies
so users without Docker/Metabase/Airflow installed can:
  - Upload their own CSV files into an isolated `data/uploaded/` workspace
  - Run the EXACT same Bronze -> Silver -> Gold -> Audit -> DQ ETL pipeline
  - Interactively explore all 5 Gold Star Schema dashboards with SVG charts
  - Inspect pipeline runs, Data Quality checks, and quarantined rejected records
  - Switch cleanly between Demo (`sample`) and User Uploaded (`uploaded`) datasets
"""

from __future__ import annotations

import argparse
import base64
import html
import json
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, List

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from config.settings import Settings, get_settings
from ingestion.load.db import DatabaseAdapter
from ingestion.validation.upload_manager import (
    clear_uploaded_workspace,
    get_allowed_files,
    get_upload_status,
    validate_and_save_upload,
)
from scripts.generate_sample_data import generate_sample_dataset
from scripts.run_pipeline import run_pipeline

_PIPELINE_LOCK = threading.Lock()
_MAX_JSON_PAYLOAD_BYTES = 100 * 1024 * 1024  # 100 MB safety guard
_UPLOADED_DW_DIR = BASE_DIR / "data" / "uploaded_dw"


def _settings_for_mode(backend: str, mode: str) -> Settings:
    """Return strictly isolated settings (separate DB directory per dataset mode)."""
    if mode == "uploaded":
        return get_settings(
            db_backend=backend,
            data_source_mode="uploaded",
            sqlite_data_dir=_UPLOADED_DW_DIR,
        )
    return get_settings(
        db_backend=backend,
        data_source_mode="sample",
    )


def _warehouse_has_gold_tables(cfg: Settings) -> bool:
    if cfg.db_backend == "sqlite":
        return (cfg.sqlite_data_dir / "gold.db").is_file()
    return True


def _empty_dashboard_payload(cfg: Settings, mode: str) -> Dict[str, Any]:
    return {
        "backend": cfg.db_backend,
        "data_source_mode": mode,
        "is_synthetic": mode == "sample",
        "has_data": False,
        "kpi": {
            "total_orders": 0,
            "delivered_orders": 0,
            "total_gmv": 0,
            "items_revenue": 0,
            "avg_order_value": 0,
        },
        "monthly": [],
        "categories": [],
        "top_products": [],
        "states": [],
        "segments": [],
        "delivery_kpi": {
            "delivered_orders": 0,
            "avg_delivery_days": 0,
            "late_orders": 0,
            "late_delivery_pct": 0,
        },
        "statuses": [],
        "payments": [],
        "installments": [],
        "reviews": [],
        "runs": [],
        "dq_checks": [],
        "rejected": [],
        "layer_counts": {"bronze": {}, "silver": {}, "gold": {}},
    }


def _query_dashboard_data(backend: str = "sqlite", mode: str = "sample") -> Dict[str, Any]:
    cfg = _settings_for_mode(backend, mode)
    if not _warehouse_has_gold_tables(cfg):
        return _empty_dashboard_payload(cfg, mode)

    with DatabaseAdapter(cfg) as db:
        def q(sql: str, params: tuple[Any, ...] = ()) -> List[Dict[str, Any]]:
            return db.fetchall_dicts(sql, params)

        kpi_rows = q(
            "SELECT COUNT(*) AS total_orders, "
            "SUM(CASE WHEN order_status = 'delivered' THEN 1 ELSE 0 END) AS delivered_orders, "
            "ROUND(COALESCE(SUM(order_total_value), 0), 2) AS total_gmv, "
            "ROUND(COALESCE(SUM(items_revenue), 0), 2) AS items_revenue, "
            "ROUND(COALESCE(AVG(CASE WHEN order_total_value > 0 THEN order_total_value END), 0), 2) AS avg_order_value "
            "FROM gold.fact_orders"
        )
        monthly = q(
            "SELECT d.year_month, COUNT(f.order_id) AS orders, "
            "ROUND(SUM(f.order_total_value), 2) AS total_revenue "
            "FROM gold.fact_orders f JOIN gold.dim_date d ON f.purchase_date_key = d.date_key "
            "GROUP BY d.year_month ORDER BY d.year_month"
        )
        categories = q(
            "SELECT p.category_name_en, COUNT(*) AS items_sold, "
            "ROUND(SUM(oi.total_item_value), 2) AS total_value "
            "FROM gold.fact_order_items oi JOIN gold.dim_products p ON oi.product_id = p.product_id "
            "GROUP BY p.category_name_en ORDER BY total_value DESC"
        )
        top_products = q(
            "SELECT p.product_id, p.category_name_en, COUNT(*) AS units_sold, "
            "ROUND(SUM(oi.price), 2) AS product_revenue "
            "FROM gold.fact_order_items oi JOIN gold.dim_products p ON oi.product_id = p.product_id "
            "GROUP BY p.product_id, p.category_name_en ORDER BY product_revenue DESC LIMIT 10"
        )
        states = q(
            "SELECT c.state, COUNT(DISTINCT c.customer_unique_id) AS unique_customers, "
            "COUNT(f.order_id) AS total_orders, "
            "ROUND(COALESCE(SUM(f.order_total_value), 0), 2) AS total_spend "
            "FROM gold.dim_customers c LEFT JOIN gold.fact_orders f ON c.customer_id = f.customer_id "
            "GROUP BY c.state ORDER BY unique_customers DESC"
        )
        segments = q(
            "SELECT CASE WHEN total_orders > 1 THEN 'Repeat Customer' ELSE 'One-Time Customer' END AS segment, "
            "COUNT(DISTINCT customer_unique_id) AS unique_customers "
            "FROM gold.dim_customers GROUP BY segment"
        )
        delivery_kpi = q(
            "SELECT COUNT(*) AS delivered_orders, "
            "ROUND(AVG(delivery_time_days), 2) AS avg_delivery_days, "
            "SUM(CASE WHEN CAST(is_late_delivery AS INTEGER) = 1 THEN 1 ELSE 0 END) AS late_orders, "
            "ROUND(100.0 * SUM(CASE WHEN CAST(is_late_delivery AS INTEGER) = 1 THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS late_delivery_pct "
            "FROM gold.fact_orders WHERE order_status = 'delivered' AND delivery_time_days IS NOT NULL"
        )
        statuses = q(
            "SELECT order_status, COUNT(*) AS order_count, "
            "ROUND(100.0 * COUNT(*) / NULLIF((SELECT COUNT(*) FROM gold.fact_orders), 0), 2) AS pct "
            "FROM gold.fact_orders GROUP BY order_status ORDER BY order_count DESC"
        )
        payments = q(
            "SELECT payment_type, COUNT(*) AS transaction_count, "
            "ROUND(SUM(payment_value), 2) AS total_payment_value, "
            "ROUND(AVG(payment_installments), 2) AS avg_installments "
            "FROM gold.fact_payments GROUP BY payment_type ORDER BY total_payment_value DESC"
        )
        installments = q(
            "SELECT payment_installments, COUNT(*) AS transaction_count, "
            "ROUND(SUM(payment_value), 2) AS total_value "
            "FROM gold.fact_payments WHERE payment_type = 'credit_card' "
            "GROUP BY payment_installments ORDER BY payment_installments"
        )
        reviews = q(
            "SELECT review_score, COUNT(*) AS review_count FROM gold.fact_reviews "
            "GROUP BY review_score ORDER BY review_score"
        )
        runs = q(
            "SELECT batch_id, started_at, finished_at, status, data_source_mode, is_synthetic, "
            "records_read, records_loaded_bronze, records_skipped_existing, records_loaded_silver, records_rejected "
            "FROM audit.pipeline_runs ORDER BY started_at DESC LIMIT 15"
        )
        latest_batch = runs[0]["batch_id"] if runs else None
        dq_checks = (
            q(
                "SELECT layer, table_name, check_name, status, failed_count, details "
                "FROM audit.data_quality_results WHERE batch_id = %s ORDER BY check_id",
                (latest_batch,),
            )
            if latest_batch
            else []
        )
        rejected = q(
            "SELECT reject_id, batch_id, table_name, rejection_reason, raw_record_json, rejected_at "
            "FROM audit.rejected_records ORDER BY reject_id DESC LIMIT 25"
        )
        layer_counts = {
            "bronze": {
                t: q(f"SELECT COUNT(*) AS c FROM bronze.{t}")[0]["c"]
                for t in ("raw_customers", "raw_orders", "raw_order_items", "raw_payments", "raw_reviews", "raw_products", "raw_sellers", "raw_geolocation", "raw_category_translation")
            },
            "silver": {
                t: q(f"SELECT COUNT(*) AS c FROM silver.{t}")[0]["c"]
                for t in ("customers", "orders", "order_items", "payments", "reviews", "products", "sellers", "geolocation", "category_translation")
            },
            "gold": {
                t: q(f"SELECT COUNT(*) AS c FROM gold.{t}")[0]["c"]
                for t in ("dim_customers", "dim_products", "dim_sellers", "dim_geolocation", "dim_date", "fact_orders", "fact_order_items", "fact_payments", "fact_reviews")
            },
        }

    return {
        "backend": cfg.db_backend,
        "data_source_mode": cfg.data_source_mode,
        "is_synthetic": cfg.is_synthetic_mode,
        "has_data": True,
        "kpi": kpi_rows[0] if kpi_rows else {},
        "monthly": monthly,
        "categories": categories,
        "top_products": top_products,
        "states": states,
        "segments": segments,
        "delivery_kpi": delivery_kpi[0] if delivery_kpi else {},
        "statuses": statuses,
        "payments": payments,
        "installments": installments,
        "reviews": reviews,
        "runs": runs,
        "dq_checks": dq_checks,
        "rejected": rejected,
        "layer_counts": layer_counts,
    }


_HTML_PAGE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>E-Commerce Data Engineering Platform</title>
<style>
  :root {
    --bg: #050814;
    --glass: rgba(15, 23, 44, 0.72);
    --glass-strong: rgba(13, 20, 40, 0.88);
    --glass-soft: rgba(25, 36, 66, 0.52);
    --border: rgba(148, 163, 209, 0.16);
    --border-glow: rgba(56, 189, 248, 0.42);
    --text: #eef3ff;
    --muted: #93a6cf;
    --cyan: #38bdf8;
    --indigo: #818cf8;
    --violet: #a78bfa;
    --emerald: #34d399;
    --amber: #fbbf24;
    --rose: #fb7185;
    --shadow: 0 14px 40px rgba(0, 0, 0, 0.42);
  }

  * { box-sizing: border-box; }
  html { scroll-behavior: smooth; }
  body {
    margin: 0;
    min-height: 100vh;
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
    background: var(--bg);
    color: var(--text);
    line-height: 1.48;
    overflow-x: hidden;
  }

  /* Ambient animated aurora backdrop */
  .aurora {
    position: fixed; inset: 0; pointer-events: none; z-index: 0; overflow: hidden;
  }
  .orb {
    position: absolute; border-radius: 50%; filter: blur(90px); opacity: 0.24;
    animation: drift 18s ease-in-out infinite alternate;
  }
  .orb-1 { width: 520px; height: 520px; background: #0ea5e9; top: -180px; left: -120px; }
  .orb-2 { width: 480px; height: 480px; background: #6366f1; top: 10%; right: -160px; animation-delay: -6s; }
  .orb-3 { width: 420px; height: 420px; background: #8b5cf6; bottom: -180px; left: 32%; animation-delay: -11s; opacity: 0.16; }

  @keyframes drift {
    0% { transform: translate(0, 0) scale(1); }
    100% { transform: translate(45px, 32px) scale(1.1); }
  }
  @keyframes fadeUp {
    from { opacity: 0; transform: translateY(14px); }
    to { opacity: 1; transform: translateY(0); }
  }
  @keyframes pulseDot {
    0%, 100% { box-shadow: 0 0 0 0 rgba(52, 211, 153, 0.7); }
    50% { box-shadow: 0 0 0 7px rgba(52, 211, 153, 0); }
  }
  @keyframes spin { to { transform: rotate(360deg); } }
  @keyframes floatY {
    0%, 100% { transform: translateY(0); }
    50% { transform: translateY(-6px); }
  }
  @keyframes barGrow {
    from { transform: scaleY(0); opacity: 0.3; }
    to { transform: scaleY(1); opacity: 1; }
  }
  @keyframes drawLine {
    from { stroke-dashoffset: 1800; }
    to { stroke-dashoffset: 0; }
  }
  @keyframes piePop {
    from { transform: scale(0.86) rotate(-14deg); opacity: 0; }
    to { transform: scale(1) rotate(0); opacity: 1; }
  }
  @keyframes toastIn {
    from { opacity: 0; transform: translateY(18px) scale(0.96); }
    to { opacity: 1; transform: translateY(0) scale(1); }
  }

  .app-shell { position: relative; z-index: 1; }

  /* Custom sleek scrollbars */
  ::-webkit-scrollbar { width: 8px; height: 8px; }
  ::-webkit-scrollbar-track { background: rgba(15,23,44,.4); }
  ::-webkit-scrollbar-thumb { background: rgba(148,163,209,.28); border-radius: 999px; }
  ::-webkit-scrollbar-thumb:hover { background: rgba(56,189,248,.5); }

  /* Header */
  header {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 14px;
    padding: 14px 26px;
    background: var(--glass-strong);
    backdrop-filter: blur(18px);
    border-bottom: 1px solid var(--border);
    position: sticky; top: 0; z-index: 30;
  }
  .brand { display: flex; align-items: center; gap: 13px; }
  .logo-box {
    width: 42px; height: 42px; border-radius: 12px;
    background: linear-gradient(135deg, rgba(56,189,248,.22), rgba(99,102,241,.28));
    border: 1px solid rgba(56,189,248,.35);
    display: grid; place-items: center;
    box-shadow: 0 0 22px rgba(56,189,248,.22);
  }
  .brand h1 {
    margin: 0; font-size: 1.08rem; font-weight: 700; letter-spacing: 0.1px;
    background: linear-gradient(90deg, #ffffff, #bae6fd 55%, #c7d2fe);
    -webkit-background-clip: text; -webkit-text-fill-color: transparent;
  }
  .brand-meta {
    display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin-top: 2px;
    font-size: 0.76rem; color: var(--muted);
  }
  .live-dot {
    width: 8px; height: 8px; border-radius: 50%; background: var(--emerald);
    display: inline-block; animation: pulseDot 2s infinite;
  }

  .badge {
    display: inline-flex; align-items: center; gap: 5px;
    padding: 3px 10px; border-radius: 999px; font-size: 0.7rem; font-weight: 600;
    letter-spacing: 0.35px; white-space: nowrap;
  }
  .badge.warn { background: rgba(251,191,36,.14); color: var(--amber); border: 1px solid rgba(251,191,36,.35); }
  .badge.ok { background: rgba(52,211,153,.14); color: var(--emerald); border: 1px solid rgba(52,211,153,.35); }
  .badge.err { background: rgba(251,113,133,.14); color: var(--rose); border: 1px solid rgba(251,113,133,.35); }
  .badge.info { background: rgba(56,189,248,.14); color: var(--cyan); border: 1px solid rgba(56,189,248,.35); }

  .actions { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
  select, button {
    display: inline-flex; align-items: center; gap: 7px;
    cursor: pointer; border: 1px solid var(--border);
    background: var(--glass-soft); color: var(--text);
    padding: 8px 14px; border-radius: 10px;
    font-size: 0.81rem; font-weight: 600;
    transition: transform .15s ease, border-color .18s ease, background .18s ease, box-shadow .18s ease;
    backdrop-filter: blur(8px);
  }
  select option { background: #0f172c; color: var(--text); }
  button:hover, select:hover {
    border-color: var(--border-glow);
    transform: translateY(-1px);
    box-shadow: 0 6px 18px rgba(0,0,0,.3);
  }
  button:active { transform: translateY(0); }
  button.primary {
    background: linear-gradient(135deg, #0284c7, #6366f1);
    border-color: rgba(125,211,252,.35);
    box-shadow: 0 6px 20px rgba(56,189,248,.24);
  }
  button.primary:hover {
    box-shadow: 0 8px 26px rgba(99,102,241,.42);
  }
  button.danger {
    background: rgba(251,113,133,.11); border-color: rgba(251,113,133,.35); color: var(--rose);
  }
  button.danger:hover { border-color: var(--rose); background: rgba(251,113,133,.2); }
  button:disabled { opacity: 0.45; cursor: not-allowed; transform: none; box-shadow: none; }
  .spin { animation: spin 0.9s linear infinite; }

  /* Tabs */
  nav {
    display: flex; gap: 6px; padding: 10px 26px;
    background: rgba(10, 16, 33, 0.78);
    backdrop-filter: blur(14px);
    border-bottom: 1px solid var(--border);
    overflow-x: auto;
  }
  nav button {
    background: transparent; border: 1px solid transparent; color: var(--muted);
    padding: 8px 14px; border-radius: 999px; white-space: nowrap;
  }
  nav button:hover {
    background: rgba(56,189,248,.08); color: #dce8ff; transform: none; box-shadow: none;
  }
  nav button.active {
    background: linear-gradient(135deg, rgba(56,189,248,.18), rgba(129,140,248,.22));
    border-color: rgba(56,189,248,.42);
    color: #ffffff;
    box-shadow: 0 0 18px rgba(56,189,248,.18);
  }

  /* Main layout */
  main { max-width: 1380px; margin: 0 auto; padding: 22px 26px 70px; }

  .tab { display: none; }
  .tab.active { display: block; }
  .tab.active .card, .tab.active .hero-empty {
    animation: fadeUp 0.42s cubic-bezier(.22,.8,.36,1) both;
  }
  .tab.active .kpis .card:nth-child(2) { animation-delay: 0.05s; }
  .tab.active .kpis .card:nth-child(3) { animation-delay: 0.1s; }
  .tab.active .kpis .card:nth-child(4) { animation-delay: 0.15s; }
  .tab.active .kpis .card:nth-child(5) { animation-delay: 0.2s; }

  .kpis {
    display: grid; grid-template-columns: repeat(auto-fit, minmax(215px, 1fr));
    gap: 15px; margin-bottom: 18px;
  }
  .grid-2 { display: grid; grid-template-columns: repeat(auto-fit, minmax(430px, 1fr)); gap: 16px; margin-bottom: 16px; }
  .grid-3 { display: grid; grid-template-columns: repeat(auto-fit, minmax(290px, 1fr)); gap: 16px; margin-bottom: 16px; }

  .card {
    background: var(--glass);
    backdrop-filter: blur(14px);
    border: 1px solid var(--border);
    border-radius: 16px;
    padding: 18px 20px;
    box-shadow: var(--shadow);
    transition: border-color 0.22s ease, transform 0.22s ease, box-shadow 0.22s ease;
    position: relative;
    overflow: hidden;
  }
  .card::before {
    content: ""; position: absolute; inset: 0 0 auto 0; height: 1px;
    background: linear-gradient(90deg, transparent, rgba(186,230,253,.28), transparent);
    pointer-events: none;
  }
  .card:hover {
    border-color: rgba(56,189,248,.34);
    transform: translateY(-2px);
    box-shadow: 0 18px 46px rgba(0, 0, 0, 0.5);
  }

  .card-head {
    display: flex; align-items: center; justify-content: space-between; gap: 10px;
    margin-bottom: 14px;
  }
  .card-title {
    display: flex; align-items: center; gap: 9px;
    font-size: 0.96rem; font-weight: 650; color: #e6efff; margin: 0;
  }
  .card-tag {
    font-size: 0.68rem; text-transform: uppercase; letter-spacing: 0.5px;
    color: var(--muted); background: rgba(148,163,209,.1);
    padding: 2px 8px; border-radius: 999px; border: 1px solid var(--border);
  }

  /* KPI cards */
  .kpi-top { display: flex; align-items: center; justify-content: space-between; gap: 10px; }
  .kpi-label { font-size: 0.74rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.55px; font-weight: 600; }
  .kpi-icon {
    width: 34px; height: 34px; border-radius: 10px; display: grid; place-items: center; flex-shrink: 0;
    border: 1px solid rgba(255,255,255,.1);
  }
  .kpi-val {
    font-size: 1.72rem; font-weight: 750; margin-top: 10px; letter-spacing: -0.4px;
    font-variant-numeric: tabular-nums;
  }
  .kpi-sub { font-size: 0.74rem; color: var(--muted); margin-top: 4px; }

  /* Horizontal Bars */
  .bar-row {
    display: grid; grid-template-columns: 155px 1fr 94px; align-items: center;
    gap: 10px; margin: 9px 0; font-size: 0.81rem; padding: 3px 4px; border-radius: 7px;
    transition: background 0.14s ease;
  }
  .bar-row:hover { background: rgba(56,189,248,.07); }
  .bar-label { color: var(--muted); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .bar-track { height: 10px; background: rgba(6, 11, 24, 0.75); border-radius: 999px; overflow: hidden; border: 1px solid rgba(148,163,209,.08); }
  .bar-fill { height: 100%; border-radius: 999px; transition: width 0.85s cubic-bezier(.22,.8,.36,1); }
  .bar-val { text-align: right; font-variant-numeric: tabular-nums; font-weight: 600; }

  /* Pie & SVG Charts */
  .pie-wrap { display: flex; flex-wrap: wrap; align-items: center; justify-content: center; gap: 22px; min-height: 225px; }
  .pie-svg { width: 205px; height: 205px; flex-shrink: 0; animation: piePop 0.65s cubic-bezier(.22,.8,.36,1) both; }
  .pie-slice { transition: transform 0.18s ease, filter 0.18s ease; transform-origin: 100px 100px; cursor: pointer; }
  .pie-slice:hover { transform: scale(1.055); filter: brightness(1.18); }
  .legend { display: flex; flex-direction: column; gap: 8px; min-width: 185px; max-width: 270px; font-size: 0.8rem; }
  .legend-item {
    display: flex; align-items: center; justify-content: space-between; gap: 10px;
    padding: 3px 6px; border-radius: 6px; transition: background 0.14s ease;
  }
  .legend-item:hover { background: rgba(148,163,209,.1); }
  .legend-left { display: flex; align-items: center; gap: 8px; min-width: 0; }
  .legend-dot { width: 10px; height: 10px; border-radius: 3px; flex-shrink: 0; box-shadow: 0 0 8px rgba(255,255,255,.15); }
  .legend-name { color: var(--text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
  .legend-val { color: var(--muted); font-variant-numeric: tabular-nums; white-space: nowrap; font-size: 0.77rem; }

  .svg-chart { width: 100%; height: 252px; display: block; overflow: visible; }
  .col-bar {
    cursor: pointer;
    transform-box: fill-box; transform-origin: bottom;
    animation: barGrow 0.65s cubic-bezier(.22,.8,.36,1) both;
    transition: filter 0.16s ease, transform 0.16s ease;
  }
  .col-bar:hover { filter: brightness(1.22); }
  .anim-line {
    stroke-dasharray: 1800;
    animation: drawLine 1.1s cubic-bezier(.22,.8,.36,1) both;
  }
  .line-pt { cursor: pointer; transition: r 0.15s ease, filter 0.15s ease; }
  .line-pt:hover { r: 7; filter: drop-shadow(0 0 6px #38bdf8); }

  /* Tables */
  table { width: 100%; border-collapse: collapse; font-size: 0.81rem; }
  th, td { text-align: left; padding: 9px 11px; border-bottom: 1px solid var(--border); }
  th {
    color: var(--muted); font-weight: 650; font-size: 0.72rem;
    text-transform: uppercase; letter-spacing: 0.45px;
    background: rgba(10, 16, 33, 0.55); position: sticky; top: 0;
  }
  tbody tr { transition: background 0.14s ease; }
  tbody tr:hover { background: rgba(56, 189, 248, 0.06); }
  td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
  .scroll { max-height: 390px; overflow: auto; border-radius: 10px; }
  .mini-track { width: 72px; height: 6px; background: rgba(6,11,24,.75); border-radius: 999px; overflow: hidden; display: inline-block; vertical-align: middle; margin-left: 7px; }
  .mini-fill { height: 100%; border-radius: 999px; background: linear-gradient(90deg, var(--cyan), var(--indigo)); }

  /* Upload zone */
  .dropzone {
    border: 2px dashed rgba(56,189,248,.35); border-radius: 16px;
    padding: 36px 24px; text-align: center;
    background: linear-gradient(135deg, rgba(14,24,48,.7), rgba(18,28,58,.45));
    transition: all 0.2s ease; cursor: pointer; margin-bottom: 14px;
  }
  .dropzone:hover, .dropzone.dragover {
    border-color: var(--cyan);
    background: linear-gradient(135deg, rgba(56,189,248,.12), rgba(99,102,241,.12));
    box-shadow: 0 0 28px rgba(56,189,248,.18);
  }
  .drop-icon {
    width: 58px; height: 58px; margin: 0 auto 12px; border-radius: 16px;
    display: grid; place-items: center;
    background: rgba(56,189,248,.14); border: 1px solid rgba(56,189,248,.35);
    color: var(--cyan); animation: floatY 3s ease-in-out infinite;
  }
  .dropzone strong { color: #bae6fd; font-size: 0.98rem; }
  .upload-controls { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 12px; }
  .chk { display: flex; align-items: center; gap: 8px; font-size: 0.83rem; color: var(--text); cursor: pointer; }
  .chk input { accent-color: var(--cyan); width: 15px; height: 15px; }
  .result-box {
    background: rgba(6,11,24,.75); border: 1px solid var(--border-glow); border-radius: 12px;
    padding: 14px 16px; font-size: 0.83rem; margin-top: 12px; display: none;
    animation: fadeUp 0.3s ease both;
  }
  .result-box.show { display: block; }
  .progress-wrap {
    width: 100%; height: 8px; background: rgba(6,11,24,.8); border-radius: 999px;
    overflow: hidden; margin-top: 8px; border: 1px solid var(--border);
  }
  .progress-bar {
    height: 100%; border-radius: 999px; width: 0%;
    background: linear-gradient(90deg, var(--cyan), var(--emerald));
    transition: width 0.6s cubic-bezier(.22,.8,.36,1);
  }

  /* Empty state hero */
  .hero-empty {
    display: none; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 16px;
    background: linear-gradient(135deg, rgba(56,189,248,.12), rgba(99,102,241,.14));
    border: 1px solid rgba(56,189,248,.35); border-radius: 16px;
    padding: 18px 22px; margin-bottom: 18px;
  }
  .hero-empty.show { display: flex; }

  /* Tooltip & Toast */
  #chart-tip {
    position: fixed; pointer-events: none; z-index: 999; display: none;
    background: rgba(9, 14, 29, 0.94); backdrop-filter: blur(10px);
    border: 1px solid var(--cyan); color: var(--text);
    padding: 7px 12px; border-radius: 9px; font-size: 0.78rem; font-weight: 500;
    box-shadow: 0 10px 28px rgba(0,0,0,.55); white-space: nowrap;
  }
  .toast {
    position: fixed; bottom: 22px; right: 22px;
    display: none; align-items: center; gap: 10px;
    padding: 12px 18px; border-radius: 12px;
    background: rgba(13, 20, 40, 0.95); backdrop-filter: blur(14px);
    border: 1px solid var(--cyan); color: var(--text); font-size: 0.84rem; font-weight: 500;
    box-shadow: 0 14px 36px rgba(0,0,0,.55); z-index: 100; max-width: 460px;
    animation: toastIn 0.25s cubic-bezier(.22,.8,.36,1) both;
  }
  .toast.show { display: flex; }
  .sub { font-size: 0.8rem; color: var(--muted); }
  code { font-family: "Cascadia Code", Consolas, monospace; font-size: 0.77rem; color: #bae6fd; }
  a.dl {
    display: inline-flex; align-items: center; gap: 5px;
    color: var(--cyan); text-decoration: none; font-size: 0.78rem; font-weight: 600;
  }
  a.dl:hover { text-decoration: underline; }

  @media (max-width: 640px) {
    .grid-2, .grid-3 { grid-template-columns: 1fr; }
    header, nav, main { padding-left: 14px; padding-right: 14px; }
    .bar-row { grid-template-columns: 115px 1fr 78px; }
  }
</style>
</head>
<body>
<div class="aurora">
  <div class="orb orb-1"></div>
  <div class="orb orb-2"></div>
  <div class="orb orb-3"></div>
</div>

<div class="app-shell">
<header>
  <div class="brand">
    <div class="logo-box" aria-hidden="true">
      <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="url(#lg)" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
        <defs><linearGradient id="lg" x1="0" y1="0" x2="24" y2="24"><stop stop-color="#38bdf8"/><stop offset="1" stop-color="#a78bfa"/></linearGradient></defs>
        <path d="M12 2 2 7l10 5 10-5-10-5z"/>
        <path d="m2 17 10 5 10-5"/>
        <path d="m2 12 10 5 10-5"/>
      </svg>
    </div>
    <div>
      <h1>E-Commerce Data Engineering Platform</h1>
      <div class="brand-meta">
        <span><span class="live-dot"></span> Live Warehouse</span>
        <span id="meta-backend"></span>
        <span id="meta-mode"></span>
      </div>
    </div>
  </div>
  <div class="actions">
    <select id="mode-select" title="Switch active dataset view (strictly isolated warehouses)">
      <option value="sample">Demo Dataset (sample)</option>
      <option value="uploaded">User Uploaded Dataset</option>
    </select>
    <button id="btn-refresh">
      <svg id="ico-refresh" width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 12a9 9 0 1 1-9-9c2.52 0 4.93 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/></svg>
      Refresh
    </button>
    <button id="btn-run-etl" class="primary">
      <svg id="ico-play" width="14" height="14" viewBox="0 0 24 24" fill="currentColor"><polygon points="6 4 20 12 6 20 6 4"/></svg>
      Run ETL Pipeline
    </button>
    <button id="btn-full-reload">
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 12a9 9 0 0 1 9-9 9.75 9.75 0 0 1 6.74 2.74L21 8"/><path d="M21 3v5h-5"/><path d="M21 12a9 9 0 0 1-9 9 9.75 9.75 0 0 1-6.74-2.74L3 16"/><path d="M8 16H3v5"/></svg>
      Full Reload
    </button>
  </div>
</header>

<nav id="tabs">
  <button data-tab="upload">
    <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 14.899A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.242"/><path d="M12 12v9"/><path d="m16 16-4-4-4 4"/></svg>
    Upload CSV
  </button>
  <button data-tab="exec" class="active">
    <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polyline points="22 7 13.5 15.5 8.5 10.5 2 17"/><polyline points="16 7 22 7 22 13"/></svg>
    Executive Sales
  </button>
  <button data-tab="prod">
    <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="m7.5 4.27 9 5.15"/><path d="M21 8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16Z"/><path d="m3.3 7 8.7 5 8.7-5"/><path d="M12 22V12"/></svg>
    Products
  </button>
  <button data-tab="cust">
    <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2"/><circle cx="9" cy="7" r="4"/><path d="M22 21v-2a4 4 0 0 0-3-3.87"/><path d="M16 3.13a4 4 0 0 1 0 7.75"/></svg>
    Customers
  </button>
  <button data-tab="deliv">
    <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M14 18V6a2 2 0 0 0-2-2H4a2 2 0 0 0-2 2v11a1 1 0 0 0 1 1h2"/><path d="M15 18H9"/><path d="M19 18h2a1 1 0 0 0 1-1v-3.65a1 1 0 0 0-.22-.624l-3.48-4.35A1 1 0 0 0 17.52 8H14"/><circle cx="17" cy="18" r="2"/><circle cx="7" cy="18" r="2"/></svg>
    Delivery &amp; Reviews
  </button>
  <button data-tab="pay">
    <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect width="20" height="14" x="2" y="5" rx="2"/><line x1="2" x2="22" y1="10" y2="10"/></svg>
    Payments
  </button>
  <button data-tab="ops">
    <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10"/><path d="m9 12 2 2 4-4"/></svg>
    Pipeline &amp; Quality
  </button>
</nav>

<main>
  <div id="empty-banner" class="hero-empty">
    <div>
      <strong>No warehouse data loaded yet for User Uploaded mode</strong>
      <div class="sub">Upload all 9 expected Olist CSV files in the isolated workspace to run the exact same Medallion ETL pipeline.</div>
    </div>
    <button class="primary" onclick="switchTab('upload')">
      <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M12 12v9"/><path d="m16 16-4-4-4 4"/><path d="M4 14.899A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.242"/></svg>
      Go to Upload CSV
    </button>
  </div>

  <!-- UPLOAD TAB -->
  <section id="tab-upload" class="tab">
    <div class="card" style="margin-bottom:16px">
      <div class="card-head">
        <h2 class="card-title">
          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#38bdf8" stroke-width="2"><path d="M4 14.899A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.242"/><path d="M12 12v9"/><path d="m16 16-4-4-4 4"/></svg>
          Upload Your Own CSV Files
        </h2>
        <span class="card-tag">Isolated: data/uploaded/</span>
      </div>
      <p class="sub" style="margin:0 0 14px">
        Every uploaded file passes the <strong>exact same pipeline</strong>:
        <code>Validate → Bronze (SHA-256 Incremental) → Silver (Clean + Quarantine) → Gold Star Schema → 14 DQ Checks → Audit Report</code>.
      </p>
      <div id="dropzone" class="dropzone">
        <div class="drop-icon">
          <svg width="28" height="28" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M4 14.899A7 7 0 1 1 15.71 8h1.79a4.5 4.5 0 0 1 2.5 8.242"/><path d="M12 12v9"/><path d="m16 16-4-4-4 4"/></svg>
        </div>
        <div><strong>Drag &amp; drop one or more CSV files here</strong></div>
        <div class="sub" style="margin-top:6px">or click to browse · Exact 9 Olist CSV names · UTF-8 · Max 50 MB each</div>
        <input type="file" id="file-input" accept=".csv,text/csv" multiple style="display:none" />
      </div>
      <div id="selected-files" class="sub" style="margin-bottom:12px"></div>
      <div class="upload-controls">
        <label class="chk">
          <input type="checkbox" id="chk-auto-run" checked />
          Auto-run full ETL pipeline when all 9 CSV files are valid
        </label>
        <div class="actions">
          <button id="btn-upload" class="primary" disabled>
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="17 8 12 3 7 8"/><line x1="12" x2="12" y1="3" y2="15"/></svg>
            Upload Selected
          </button>
          <button id="btn-run-uploaded" disabled>
            <svg width="14" height="14" viewBox="0 0 24 24" fill="currentColor"><polygon points="6 4 20 12 6 20 6 4"/></svg>
            Run on Uploaded
          </button>
          <button id="btn-clear-upload" class="danger">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M3 6h18"/><path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6"/><path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2"/></svg>
            Clear Uploads
          </button>
        </div>
      </div>
      <div id="upload-result" class="result-box"></div>
    </div>

    <div class="card">
      <div class="card-head">
        <h2 class="card-title">
          <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#34d399" stroke-width="2"><path d="M9 11l3 3L22 4"/><path d="M21 12v7a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h11"/></svg>
          Required Files Checklist (<span id="upload-progress">0 / 9</span>)
        </h2>
        <span id="upload-ready-badge" class="badge warn">Waiting for files</span>
      </div>
      <div class="progress-wrap" style="margin-bottom:14px"><div id="upload-progress-bar" class="progress-bar"></div></div>
      <div class="scroll"><table id="tbl-upload-checklist"></table></div>
    </div>
  </section>

  <!-- EXECUTIVE TAB -->
  <section id="tab-exec" class="tab active">
    <div class="kpis" id="exec-kpis"></div>
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#38bdf8" stroke-width="2"><polyline points="22 7 13.5 15.5 8.5 10.5 2 17"/></svg>Monthly Revenue Trend</h2><span class="card-tag">Area Line</span></div>
        <div id="chart-monthly-line"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#818cf8" stroke-width="2"><line x1="12" x2="12" y1="20" y2="10"/><line x1="18" x2="18" y1="20" y2="4"/><line x1="6" x2="6" y1="20" y2="16"/></svg>Monthly Order Volume</h2><span class="card-tag">Column Bar</span></div>
        <div id="chart-monthly-col"></div>
      </div>
    </div>
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#34d399" stroke-width="2"><path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/></svg>Order Status Share</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-exec-status"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#fbbf24" stroke-width="2"><line x1="4" x2="20" y1="6" y2="6"/><line x1="4" x2="14" y1="12" y2="12"/><line x1="4" x2="10" y1="18" y2="18"/></svg>Top Categories by Revenue</h2><span class="card-tag">Horizontal Bar</span></div>
        <div id="chart-exec-cats"></div>
      </div>
    </div>
  </section>

  <!-- PRODUCTS TAB -->
  <section id="tab-prod" class="tab">
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#38bdf8" stroke-width="2"><line x1="12" x2="12" y1="20" y2="10"/><line x1="18" x2="18" y1="20" y2="4"/><line x1="6" x2="6" y1="20" y2="14"/></svg>Revenue by Product Category</h2><span class="card-tag">Column Bar</span></div>
        <div id="chart-categories-col"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#a78bfa" stroke-width="2"><path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/></svg>Units Sold Share by Category</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-categories"></div>
      </div>
    </div>
    <div class="card">
      <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#fbbf24" stroke-width="2"><polygon points="12 2 15.09 8.26 22 9.27 17 14.14 18.18 21.02 12 17.77 5.82 21.02 7 14.14 2 9.27 8.91 8.26 12 2"/></svg>Top 10 Selling Products</h2><span class="card-tag">Gold Fact Table</span></div>
      <div class="scroll"><table id="tbl-top-products"></table></div>
    </div>
  </section>

  <!-- CUSTOMERS TAB -->
  <section id="tab-cust" class="tab">
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#38bdf8" stroke-width="2"><line x1="12" x2="12" y1="20" y2="10"/><line x1="18" x2="18" y1="20" y2="4"/><line x1="6" x2="6" y1="20" y2="15"/></svg>Unique Customers by State</h2><span class="card-tag">Column Bar</span></div>
        <div id="chart-states-col"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#34d399" stroke-width="2"><path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/></svg>Repeat vs One-Time Customers</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-segments"></div>
      </div>
    </div>
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#818cf8" stroke-width="2"><path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/></svg>Spend Share — Top States</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-states-spend"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#fbbf24" stroke-width="2"><path d="M20 10c0 6-8 12-8 12s-8-6-8-12a8 8 0 0 1 16 0Z"/><circle cx="12" cy="10" r="3"/></svg>Orders &amp; Distribution by State</h2><span class="card-tag">Horizontal Bar</span></div>
        <div id="chart-states"></div>
      </div>
    </div>
  </section>

  <!-- DELIVERY TAB -->
  <section id="tab-deliv" class="tab">
    <div class="kpis" id="deliv-kpis"></div>
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#34d399" stroke-width="2"><circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/></svg>On-Time vs Late Deliveries</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-ontime"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#fbbf24" stroke-width="2"><polygon points="12 2 15.09 8.26 22 9.27 17 14.14 18.18 21.02 12 17.77 5.82 21.02 7 14.14 2 9.27 8.91 8.26 12 2"/></svg>Review Score Distribution (1–5★)</h2><span class="card-tag">Column Bar</span></div>
        <div id="chart-reviews-col"></div>
      </div>
    </div>
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#818cf8" stroke-width="2"><path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/></svg>Order Status Share</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-statuses"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#38bdf8" stroke-width="2"><line x1="4" x2="20" y1="6" y2="6"/><line x1="4" x2="14" y1="12" y2="12"/><line x1="4" x2="10" y1="18" y2="18"/></svg>Review Score Breakdown</h2><span class="card-tag">Horizontal Bar</span></div>
        <div id="chart-reviews"></div>
      </div>
    </div>
  </section>

  <!-- PAYMENTS TAB -->
  <section id="tab-pay" class="tab">
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#38bdf8" stroke-width="2"><path d="M21.21 15.89A10 10 0 1 1 8 2.83"/><path d="M22 12A10 10 0 0 0 12 2v10z"/></svg>Payment Method Share</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-payments"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#818cf8" stroke-width="2"><line x1="12" x2="12" y1="20" y2="10"/><line x1="18" x2="18" y1="20" y2="4"/><line x1="6" x2="6" y1="20" y2="14"/></svg>Payment Value by Method</h2><span class="card-tag">Column Bar</span></div>
        <div id="chart-payments-col"></div>
      </div>
    </div>
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#34d399" stroke-width="2"><rect width="20" height="14" x="2" y="5" rx="2"/><line x1="2" x2="22" y1="10" y2="10"/></svg>Credit Card Installments</h2><span class="card-tag">Column Bar</span></div>
        <div id="chart-installments-col"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#fbbf24" stroke-width="2"><line x1="4" x2="20" y1="6" y2="6"/><line x1="4" x2="14" y1="12" y2="12"/><line x1="4" x2="10" y1="18" y2="18"/></svg>Payment Details</h2><span class="card-tag">Horizontal Bar</span></div>
        <div id="chart-payments"></div>
      </div>
    </div>
  </section>

  <!-- OPS TAB -->
  <section id="tab-ops" class="tab">
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#38bdf8" stroke-width="2"><path d="M12 2 2 7l10 5 10-5-10-5z"/><path d="m2 17 10 5 10-5"/><path d="m2 12 10 5 10-5"/></svg>Medallion Layer Total Rows</h2><span class="card-tag">Bronze → Gold</span></div>
        <div id="chart-layers-col"></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#34d399" stroke-width="2"><path d="M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10"/><path d="m9 12 2 2 4-4"/></svg>Data Quality Checks</h2><span class="card-tag">Donut Pie</span></div>
        <div id="pie-dq"></div>
      </div>
    </div>
    <div class="grid-3" id="layer-counts"></div>
    <div class="card" style="margin-bottom:16px">
      <div class="card-head"><h2 class="card-title"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="#818cf8" stroke-width="2"><circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/></svg>Recent Pipeline Runs</h2><span class="card-tag">audit.pipeline_runs</span></div>
      <div class="scroll"><table id="tbl-runs"></table></div>
    </div>
    <div class="grid-2">
      <div class="card">
        <div class="card-head"><h2 class="card-title">Automated Data Quality Checks</h2><span class="card-tag">audit.data_quality_results</span></div>
        <div class="scroll"><table id="tbl-dq"></table></div>
      </div>
      <div class="card">
        <div class="card-head"><h2 class="card-title">Quarantined Invalid Records</h2><span class="card-tag">audit.rejected_records</span></div>
        <div class="scroll"><table id="tbl-rejected"></table></div>
      </div>
    </div>
  </section>
</main>
</div>

<div id="chart-tip"></div>
<div class="toast" id="toast"><span id="toast-icon"></span><span id="toast-msg"></span></div>

<script>
const PALETTE = ['#38bdf8', '#818cf8', '#34d399', '#fbbf24', '#fb7185', '#a78bfa', '#2dd4bf', '#fb923c', '#60a5fa', '#f472b6'];
const fmtMoney = v => '$' + Number(v || 0).toLocaleString(undefined, {minimumFractionDigits:2, maximumFractionDigits:2});
const fmtInt = v => Number(v || 0).toLocaleString();
const fmtBytes = b => b < 1024 ? b + ' B' : (b < 1048576 ? (b/1024).toFixed(1) + ' KB' : (b/1048576).toFixed(2) + ' MB');
const esc = s => String(s ?? '').replace(/[&<>"']/g, m => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]));

const ICONS = {
  orders: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M6 2 3 6v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2V6l-3-4Z"/><path d="M3 6h18"/><path d="M16 10a4 4 0 0 1-8 0"/></svg>',
  check: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M22 11.08V12a10 10 0 1 1-5.93-9.14"/><polyline points="22 4 12 14.01 9 11.01"/></svg>',
  dollar: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><line x1="12" x2="12" y1="2" y2="22"/><path d="M17 5H9.5a3.5 3.5 0 0 0 0 7h5a3.5 3.5 0 0 1 0 7H6"/></svg>',
  box: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m7.5 4.27 9 5.15"/><path d="M21 8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16Z"/></svg>',
  trend: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="22 7 13.5 15.5 8.5 10.5 2 17"/></svg>',
  truck: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M14 18V6a2 2 0 0 0-2-2H4a2 2 0 0 0-2 2v11a1 1 0 0 0 1 1h2"/><path d="M15 18H9"/><path d="M19 18h2a1 1 0 0 0 1-1v-3.65a1 1 0 0 0-.22-.624l-3.48-4.35A1 1 0 0 0 17.52 8H14"/><circle cx="17" cy="18" r="2"/><circle cx="7" cy="18" r="2"/></svg>',
  clock: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="10"/><polyline points="12 6 12 12 16 14"/></svg>',
  alert: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3Z"/><line x1="12" x2="12" y1="9" y2="13"/><line x1="12" x2="12.01" y1="17" y2="17"/></svg>',
  pct: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><line x1="19" x2="5" y1="5" y2="19"/><circle cx="6.5" cy="6.5" r="2.5"/><circle cx="17.5" cy="17.5" r="2.5"/></svg>',
  dl: '<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" x2="12" y1="15" y2="3"/></svg>',
};

let pendingFiles = [];

function showToast(msg, kind = 'info') {
  const t = document.getElementById('toast');
  const iconMap = {
    ok: '<span style="color:#34d399;font-weight:700">✓</span>',
    err: '<span style="color:#fb7185;font-weight:700">✕</span>',
    info: '<span style="color:#38bdf8;font-weight:700">●</span>',
  };
  document.getElementById('toast-icon').innerHTML = iconMap[kind] || iconMap.info;
  document.getElementById('toast-msg').textContent = msg;
  t.style.borderColor = kind === 'ok' ? '#34d399' : (kind === 'err' ? '#fb7185' : '#38bdf8');
  t.classList.add('show');
  clearTimeout(window._tt);
  window._tt = setTimeout(() => t.classList.remove('show'), 4800);
}

function switchTab(tabId) {
  document.querySelectorAll('#tabs button').forEach(b => b.classList.toggle('active', b.dataset.tab === tabId));
  document.querySelectorAll('.tab').forEach(t => {
    const active = t.id === 'tab-' + tabId;
    if (active) {
      t.classList.remove('active');
      void t.offsetWidth; // restart subtle fadeUp animations on tab switch
      t.classList.add('active');
    } else {
      t.classList.remove('active');
    }
  });
}

function bindTooltips(container) {
  const tip = document.getElementById('chart-tip');
  container.querySelectorAll('[data-tip]').forEach(el => {
    el.addEventListener('mouseenter', () => {
      tip.textContent = el.getAttribute('data-tip');
      tip.style.display = 'block';
    });
    el.addEventListener('mousemove', e => {
      tip.style.left = Math.min(window.innerWidth - 220, e.clientX + 14) + 'px';
      tip.style.top = Math.max(12, e.clientY - 34) + 'px';
    });
    el.addEventListener('mouseleave', () => { tip.style.display = 'none'; });
  });
}

function animateNumber(el, target, formatFn, duration = 680) {
  const start = performance.now();
  const numTarget = Number(target || 0);
  function step(now) {
    const p = Math.min(1, (now - start) / duration);
    const eased = 1 - Math.pow(1 - p, 3);
    el.textContent = formatFn(numTarget * eased);
    if (p < 1) requestAnimationFrame(step);
    else el.textContent = formatFn(numTarget);
  }
  requestAnimationFrame(step);
}

function renderKpis(id, cards) {
  const el = document.getElementById(id);
  el.innerHTML = cards.map((c, idx) =>
    `<div class="card">
      <div class="kpi-top">
        <span class="kpi-label">${esc(c.label)}</span>
        <span class="kpi-icon" style="background:${c.bg};color:${c.color}">${c.icon}</span>
      </div>
      <div class="kpi-val" id="${id}_v_${idx}">${esc(c.format(0))}</div>
      <div class="kpi-sub">${esc(c.sub || '')}</div>
    </div>`
  ).join('');
  cards.forEach((c, idx) => {
    animateNumber(document.getElementById(`${id}_v_${idx}`), c.value, c.format);
  });
}

function groupTopN(items, n, labelFn, valFn, otherLabel = 'Others') {
  const sorted = [...items].sort((a, b) => valFn(b) - valFn(a));
  if (sorted.length <= n) return sorted.map(x => ({ label: labelFn(x), value: valFn(x) }));
  const top = sorted.slice(0, n).map(x => ({ label: labelFn(x), value: valFn(x) }));
  const rest = sorted.slice(n).reduce((s, x) => s + valFn(x), 0);
  if (rest > 0) top.push({ label: otherLabel, value: rest });
  return top;
}

function renderPie(id, slices, formatFn, centerLabel = 'Total', colors = PALETTE) {
  const el = document.getElementById(id);
  const valid = slices.filter(s => Number(s.value) > 0);
  const total = valid.reduce((s, x) => s + Number(x.value), 0);
  if (!total) { el.innerHTML = '<div class="sub">No records.</div>'; return; }

  const cx = 100, cy = 100, r = 83, ir = 50;
  let angle = -Math.PI / 2;
  const paths = valid.map((s, i) => {
    const val = Number(s.value);
    const frac = val / total;
    const col = colors[i % colors.length];
    const pct = (frac * 100).toFixed(1);
    const tip = `${s.label}: ${formatFn(val)} (${pct}%)`;
    if (valid.length === 1 || frac >= 0.9999) {
      return `<circle class="pie-slice" cx="${cx}" cy="${cy}" r="${(r+ir)/2}" fill="none" stroke="${col}" stroke-width="${r-ir}" data-tip="${esc(tip)}"/>`;
    }
    const end = angle + frac * Math.PI * 2;
    const large = frac > 0.5 ? 1 : 0;
    const x1 = cx + r * Math.cos(angle), y1 = cy + r * Math.sin(angle);
    const x2 = cx + r * Math.cos(end), y2 = cy + r * Math.sin(end);
    const x3 = cx + ir * Math.cos(end), y3 = cy + ir * Math.sin(end);
    const x4 = cx + ir * Math.cos(angle), y4 = cy + ir * Math.sin(angle);
    angle = end;
    const d = `M ${x1} ${y1} A ${r} ${r} 0 ${large} 1 ${x2} ${y2} L ${x3} ${y3} A ${ir} ${ir} 0 ${large} 0 ${x4} ${y4} Z`;
    return `<path class="pie-slice" d="${d}" fill="${col}" stroke="rgba(10,16,33,.9)" stroke-width="1.6" data-tip="${esc(tip)}"/>`;
  }).join('');

  const legend = valid.map((s, i) => {
    const val = Number(s.value);
    const pct = ((val / total) * 100).toFixed(1);
    return `<div class="legend-item">
      <div class="legend-left"><span class="legend-dot" style="background:${colors[i % colors.length]}"></span><span class="legend-name" title="${esc(s.label)}">${esc(s.label)}</span></div>
      <span class="legend-val">${pct}% · ${esc(formatFn(val))}</span>
    </div>`;
  }).join('');

  const centerText = total >= 10000 ? (total/1000).toFixed(1) + 'k' : (Number.isInteger(total) ? fmtInt(total) : formatFn(total));
  el.innerHTML = `<div class="pie-wrap">
    <svg class="pie-svg" viewBox="0 0 200 200">
      ${paths}
      <text x="100" y="95" text-anchor="middle" fill="#93a6cf" font-size="10">${esc(centerLabel)}</text>
      <text x="100" y="115" text-anchor="middle" fill="#eef3ff" font-size="16" font-weight="750">${esc(centerText)}</text>
    </svg>
    <div class="legend">${legend}</div>
  </div>`;
  bindTooltips(el);
}

function renderColumnBar(id, items, labelFn, valFn, formatFn, colorFn = null) {
  const el = document.getElementById(id);
  if (!items.length) { el.innerHTML = '<div class="sub">No records.</div>'; return; }
  const W = 560, H = 232, padL = 56, padR = 14, padT = 18, padB = 48;
  const cw = W - padL - padR, ch = H - padT - padB;
  const vals = items.map(x => Number(valFn(x)));
  const max = Math.max(1, ...vals) * 1.12;
  const step = cw / items.length;
  const bw = Math.max(10, Math.min(46, step * 0.65));

  const grid = [0, 0.25, 0.5, 0.75, 1].map(f => {
    const y = padT + ch - f * ch;
    const gv = max * f;
    const gl = gv >= 1000 ? (gv/1000).toFixed(gv>=10000?0:1) + 'k' : Math.round(gv);
    return `<line x1="${padL}" y1="${y}" x2="${W-padR}" y2="${y}" stroke="rgba(148,163,209,.16)" stroke-dasharray="3 3" stroke-width="1"/>
            <text x="${padL-8}" y="${y+4}" text-anchor="end" fill="#93a6cf" font-size="10">${gl}</text>`;
  }).join('');

  const bars = items.map((x, i) => {
    const v = vals[i];
    const bh = Math.max(2, (v / max) * ch);
    const bx = padL + i * step + (step - bw) / 2;
    const by = padT + ch - bh;
    const lbl = String(labelFn(x));
    const shortLbl = lbl.length > 9 ? lbl.slice(0, 8) + '…' : lbl;
    const col = colorFn ? colorFn(x, i) : PALETTE[i % 2 === 0 ? 0 : 1];
    const tip = `${lbl}: ${formatFn(v)}`;
    const delay = (i * 0.035).toFixed(3);
    return `<rect class="col-bar" style="animation-delay:${delay}s" x="${bx}" y="${by}" width="${bw}" height="${bh}" rx="5" fill="${col}" data-tip="${esc(tip)}"/>
            <text x="${bx + bw/2}" y="${H - padB + 16}" text-anchor="middle" fill="#93a6cf" font-size="9.5" transform="rotate(-24 ${bx+bw/2} ${H-padB+16})">${esc(shortLbl)}</text>`;
  }).join('');

  el.innerHTML = `<svg class="svg-chart" viewBox="0 0 ${W} ${H}">${grid}${bars}</svg>`;
  bindTooltips(el);
}

function renderAreaLine(id, items, labelFn, valFn, formatFn) {
  const el = document.getElementById(id);
  if (!items.length) { el.innerHTML = '<div class="sub">No records.</div>'; return; }
  const W = 560, H = 232, padL = 56, padR = 16, padT = 18, padB = 46;
  const cw = W - padL - padR, ch = H - padT - padB;
  const vals = items.map(x => Number(valFn(x)));
  const max = Math.max(1, ...vals) * 1.15;
  const n = items.length;
  const px = i => padL + (n === 1 ? cw / 2 : (i / (n - 1)) * cw);
  const py = v => padT + ch - (v / max) * ch;

  const grid = [0, 0.25, 0.5, 0.75, 1].map(f => {
    const y = padT + ch - f * ch;
    const gv = max * f;
    const gl = gv >= 1000 ? '$' + (gv/1000).toFixed(0) + 'k' : '$' + Math.round(gv);
    return `<line x1="${padL}" y1="${y}" x2="${W-padR}" y2="${y}" stroke="rgba(148,163,209,.16)" stroke-dasharray="3 3" stroke-width="1"/>
            <text x="${padL-8}" y="${y+4}" text-anchor="end" fill="#93a6cf" font-size="10">${gl}</text>`;
  }).join('');

  const pts = vals.map((v, i) => `${px(i)},${py(v)}`).join(' ');
  const area = `${padL},${padT+ch} ${pts} ${px(n-1)},${padT+ch}`;
  const gid = 'grad_' + id;
  const dots = items.map((x, i) => {
    const v = vals[i];
    const lbl = String(labelFn(x));
    const showLbl = n <= 12 || i % Math.ceil(n / 8) === 0 || i === n - 1;
    const xText = showLbl ? `<text x="${px(i)}" y="${H-padB+17}" text-anchor="middle" fill="#93a6cf" font-size="9.5" transform="rotate(-20 ${px(i)} ${H-padB+17})">${esc(lbl)}</text>` : '';
    return `<circle class="line-pt" cx="${px(i)}" cy="${py(v)}" r="4.3" fill="#38bdf8" stroke="#050814" stroke-width="1.8" data-tip="${esc(lbl + ': ' + formatFn(v))}"/>${xText}`;
  }).join('');

  el.innerHTML = `<svg class="svg-chart" viewBox="0 0 ${W} ${H}">
    <defs><linearGradient id="${gid}" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#38bdf8" stop-opacity="0.4"/><stop offset="100%" stop-color="#818cf8" stop-opacity="0.02"/></linearGradient></defs>
    ${grid}
    <polygon points="${area}" fill="url(#${gid})"/>
    <polyline class="anim-line" points="${pts}" fill="none" stroke="#38bdf8" stroke-width="2.6" stroke-linejoin="round" stroke-linecap="round"/>
    ${dots}
  </svg>`;
  bindTooltips(el);
}

function renderBars(id, items, labelFn, valFn, formatFn) {
  const el = document.getElementById(id);
  const max = Math.max(1, ...items.map(valFn));
  el.innerHTML = items.map((x, i) => {
    const v = valFn(x);
    const pct = Math.max(2, Math.round((v / max) * 100));
    const col = PALETTE[i % PALETTE.length];
    return `<div class="bar-row" data-tip="${esc(labelFn(x) + ': ' + formatFn(v))}">
      <div class="bar-label" title="${esc(labelFn(x))}">${esc(labelFn(x))}</div>
      <div class="bar-track"><div class="bar-fill" data-w="${pct}" style="width:0%;background:${col}"></div></div>
      <div class="bar-val">${esc(formatFn(v))}</div>
    </div>`;
  }).join('') || '<div class="sub">No records.</div>';
  requestAnimationFrame(() => {
    el.querySelectorAll('.bar-fill').forEach(b => { b.style.width = b.getAttribute('data-w') + '%'; });
  });
  bindTooltips(el);
}

function renderDashboard(d) {
  document.getElementById('mode-select').value = d.data_source_mode;
  document.getElementById('meta-backend').innerHTML = `<span class="badge info">${esc(d.backend.toUpperCase())}</span>`;
  document.getElementById('meta-mode').innerHTML = d.data_source_mode === 'uploaded'
    ? `<span class="badge ok">● USER UPLOADED</span>`
    : `<span class="badge warn">● DEMO DATA (sample)</span>`;
  document.getElementById('empty-banner').classList.toggle('show', !d.has_data);

  renderKpis('exec-kpis', [
    { label: 'Total Orders', value: d.kpi.total_orders, format: fmtInt, sub: 'Unique orders in Gold', icon: ICONS.orders, bg: 'rgba(56,189,248,.16)', color: '#38bdf8' },
    { label: 'Delivered Orders', value: d.kpi.delivered_orders, format: fmtInt, sub: 'Completed fulfillment', icon: ICONS.check, bg: 'rgba(52,211,153,.16)', color: '#34d399' },
    { label: 'Total GMV', value: d.kpi.total_gmv, format: fmtMoney, sub: 'Items + freight revenue', icon: ICONS.dollar, bg: 'rgba(129,140,248,.18)', color: '#a5b4fc' },
    { label: 'Items Revenue', value: d.kpi.items_revenue, format: fmtMoney, sub: 'Net merchandise value', icon: ICONS.box, bg: 'rgba(167,139,250,.18)', color: '#c4b5fd' },
    { label: 'Avg Order Value', value: d.kpi.avg_order_value, format: fmtMoney, sub: 'Mean basket total', icon: ICONS.trend, bg: 'rgba(251,191,36,.16)', color: '#fbbf24' },
  ]);
  renderAreaLine('chart-monthly-line', d.monthly, x => x.year_month, x => Number(x.total_revenue), fmtMoney);
  renderColumnBar('chart-monthly-col', d.monthly, x => x.year_month, x => Number(x.orders), fmtInt, () => '#818cf8');
  renderPie('pie-exec-status', groupTopN(d.statuses, 5, x => x.order_status, x => Number(x.order_count)), fmtInt, 'Orders');
  renderBars('chart-exec-cats', d.categories.slice(0, 6), x => x.category_name_en, x => Number(x.total_value), fmtMoney);

  renderColumnBar('chart-categories-col', d.categories.slice(0, 10), x => x.category_name_en, x => Number(x.total_value), fmtMoney, (_, i) => PALETTE[i % PALETTE.length]);
  renderPie('pie-categories', groupTopN(d.categories, 6, x => x.category_name_en, x => Number(x.items_sold)), fmtInt, 'Units');
  const maxProdRev = Math.max(1, ...d.top_products.map(p => Number(p.product_revenue)));
  document.getElementById('tbl-top-products').innerHTML =
    '<thead><tr><th>Product ID</th><th>Category</th><th class="num">Units</th><th class="num">Revenue</th></tr></thead><tbody>' +
    d.top_products.map(p => {
      const mp = Math.max(4, Math.round((Number(p.product_revenue) / maxProdRev) * 100));
      return `<tr><td><code>${esc(p.product_id.slice(0,12))}…</code></td><td>${esc(p.category_name_en)}</td><td class="num">${fmtInt(p.units_sold)}</td><td class="num">${fmtMoney(p.product_revenue)}<span class="mini-track"><span class="mini-fill" style="width:${mp}%"></span></span></td></tr>`;
    }).join('') +
    '</tbody>';

  renderColumnBar('chart-states-col', d.states.slice(0, 12), x => x.state, x => Number(x.unique_customers), fmtInt, (_, i) => PALETTE[i % PALETTE.length]);
  renderPie('pie-segments', d.segments.map(s => ({ label: s.segment, value: Number(s.unique_customers) })), fmtInt, 'Customers', ['#38bdf8', '#34d399']);
  renderPie('pie-states-spend', groupTopN(d.states, 5, x => x.state, x => Number(x.total_spend)), fmtMoney, 'Spend');
  renderBars('chart-states', d.states, x => `${x.state} (${fmtInt(x.total_orders)} ord)`, x => Number(x.unique_customers), fmtInt);

  const onTimeCount = Math.max(0, Number(d.delivery_kpi.delivered_orders || 0) - Number(d.delivery_kpi.late_orders || 0));
  const lateCount = Number(d.delivery_kpi.late_orders || 0);
  renderKpis('deliv-kpis', [
    { label: 'Delivered Orders', value: d.delivery_kpi.delivered_orders, format: fmtInt, sub: 'Orders with timestamp', icon: ICONS.truck, bg: 'rgba(52,211,153,.16)', color: '#34d399' },
    { label: 'Avg Delivery Days', value: d.delivery_kpi.avg_delivery_days, format: v => Number(v).toFixed(2) + ' d', sub: 'Purchase → delivery', icon: ICONS.clock, bg: 'rgba(56,189,248,.16)', color: '#38bdf8' },
    { label: 'Late Orders', value: lateCount, format: fmtInt, sub: 'Past estimated date', icon: ICONS.alert, bg: 'rgba(251,113,133,.16)', color: '#fb7185' },
    { label: 'Late Delivery Rate', value: d.delivery_kpi.late_delivery_pct, format: v => Number(v).toFixed(2) + '%', sub: 'SLA miss percentage', icon: ICONS.pct, bg: 'rgba(251,191,36,.16)', color: '#fbbf24' },
  ]);
  renderPie('pie-ontime', [
    { label: 'On Time', value: onTimeCount },
    { label: 'Late Delivery', value: lateCount },
  ], fmtInt, 'Delivered', ['#34d399', '#fb7185']);
  const revColors = { '1': '#fb7185', '2': '#fb923c', '3': '#fbbf24', '4': '#38bdf8', '5': '#34d399' };
  renderColumnBar('chart-reviews-col', d.reviews, x => `${x.review_score} ★`, x => Number(x.review_count), fmtInt, x => revColors[String(x.review_score)] || '#38bdf8');
  renderPie('pie-statuses', groupTopN(d.statuses, 5, x => x.order_status, x => Number(x.order_count)), fmtInt, 'Orders');
  renderBars('chart-reviews', d.reviews, x => `${x.review_score} ★`, x => Number(x.review_count), fmtInt);

  renderPie('pie-payments', d.payments.map(p => ({ label: p.payment_type, value: Number(p.total_payment_value) })), fmtMoney, 'Paid');
  renderColumnBar('chart-payments-col', d.payments, x => x.payment_type, x => Number(x.total_payment_value), fmtMoney, (_, i) => PALETTE[i % PALETTE.length]);
  renderColumnBar('chart-installments-col', d.installments, x => `${x.payment_installments}x`, x => Number(x.total_value), fmtMoney, () => '#34d399');
  renderBars('chart-payments', d.payments, x => `${x.payment_type} (${fmtInt(x.transaction_count)})`, x => Number(x.total_payment_value), fmtMoney);

  const layerTotals = ['bronze', 'silver', 'gold'].map(l => ({
    label: l.toUpperCase(),
    value: Object.values(d.layer_counts[l] || {}).reduce((s, c) => s + Number(c || 0), 0),
  }));
  renderColumnBar('chart-layers-col', layerTotals, x => x.label, x => x.value, fmtInt, (_, i) => ['#fbbf24', '#38bdf8', '#34d399'][i]);
  const dqPass = d.dq_checks.filter(c => c.status === 'PASS').length;
  const dqFail = d.dq_checks.filter(c => c.status !== 'PASS').length;
  renderPie('pie-dq', [{ label: 'PASS', value: dqPass }, { label: 'FAIL', value: dqFail }], fmtInt, 'Checks', ['#34d399', '#fb7185']);

  document.getElementById('layer-counts').innerHTML = ['bronze','silver','gold'].map((layer, i) => {
    const tagCol = ['warn','info','ok'][i];
    const entries = Object.entries(d.layer_counts[layer] || {});
    const rows = entries.map(([t,c]) => `<tr><td><code>${esc(t)}</code></td><td class="num">${fmtInt(c)}</td></tr>`).join('')
      || '<tr><td class="sub">No tables yet</td></tr>';
    return `<div class="card"><div class="card-head"><h2 class="card-title">${layer.toUpperCase()} Layer</h2><span class="badge ${tagCol}">${entries.length} tables</span></div><table>${rows}</table></div>`;
  }).join('');

  document.getElementById('tbl-runs').innerHTML =
    '<thead><tr><th>Batch ID</th><th>Mode</th><th>Started (UTC)</th><th>Status</th><th class="num">Read</th><th class="num">Bronze Ins.</th><th class="num">Silver</th><th class="num">Rejected</th></tr></thead><tbody>' +
    d.runs.map(r => `<tr><td><code>${esc(r.batch_id)}</code></td><td>${esc(r.data_source_mode)}</td><td>${esc(r.started_at)}</td><td><span class="badge ${r.status==='SUCCESS'?'ok':'err'}">${esc(r.status)}</span></td><td class="num">${fmtInt(r.records_read)}</td><td class="num">${fmtInt(r.records_loaded_bronze)}</td><td class="num">${fmtInt(r.records_loaded_silver)}</td><td class="num">${fmtInt(r.records_rejected)}</td></tr>`).join('') +
    '</tbody>';

  document.getElementById('tbl-dq').innerHTML =
    '<thead><tr><th>Layer</th><th>Table</th><th>Check</th><th>Status</th><th class="num">Failed</th></tr></thead><tbody>' +
    d.dq_checks.map(c => `<tr><td>${esc(c.layer)}</td><td><code>${esc(c.table_name)}</code></td><td>${esc(c.check_name)}</td><td><span class="badge ${c.status==='PASS'?'ok':'err'}">${esc(c.status)}</span></td><td class="num">${fmtInt(c.failed_count)}</td></tr>`).join('') +
    '</tbody>';

  document.getElementById('tbl-rejected').innerHTML =
    '<thead><tr><th>Table</th><th>Reason</th><th>Raw Payload</th></tr></thead><tbody>' +
    d.rejected.map(r => `<tr><td><code>${esc(r.table_name)}</code></td><td>${esc(r.rejection_reason)}</td><td><code>${esc(String(r.raw_record_json).slice(0,95))}…</code></td></tr>`).join('') +
    '</tbody>';
}

function renderUploadStatus(u) {
  document.getElementById('upload-progress').textContent = `${u.uploaded_count} / ${u.expected_count}`;
  document.getElementById('upload-progress-bar').style.width = `${Math.round((u.uploaded_count / Math.max(1, u.expected_count)) * 100)}%`;
  const b = document.getElementById('upload-ready-badge');
  b.className = 'badge ' + (u.ready_to_run ? 'ok' : 'warn');
  b.textContent = u.ready_to_run ? '✓ All 9 files valid — Ready' : `${u.expected_count - u.uploaded_count} file(s) missing`;
  document.getElementById('btn-run-uploaded').disabled = !u.ready_to_run;

  document.getElementById('tbl-upload-checklist').innerHTML =
    '<thead><tr><th>Expected Filename</th><th>Status</th><th class="num">Rows</th><th class="num">Size</th><th>SHA-256</th><th>Template</th></tr></thead><tbody>' +
    u.files.map(f => {
      const badge = f.is_valid
        ? '<span class="badge ok">✓ VALID</span>'
        : (f.uploaded ? `<span class="badge err" title="${esc(f.errors.join('; '))}">✕ INVALID</span>` : '<span class="badge warn">MISSING</span>');
      return `<tr>
        <td><code>${esc(f.filename)}</code></td>
        <td>${badge}</td>
        <td class="num">${fmtInt(f.row_count)}</td>
        <td class="num">${f.uploaded ? fmtBytes(f.file_size_bytes) : '—'}</td>
        <td><code>${esc(f.sha256_prefix || '—')}</code></td>
        <td><a class="dl" href="/api/sample-file?name=${encodeURIComponent(f.filename)}">${ICONS.dl}Sample CSV</a></td>
      </tr>`;
    }).join('') +
    '</tbody>';
}

function formatRunSummary(data) {
  return `<strong style="color:#34d399">✓ Pipeline ${esc(data.status)}</strong> — Batch <code>${esc(data.batch_id)}</code> (mode: <code>${esc(data.settings.data_source_mode)}</code>)<br>` +
    `Bronze: read <b>${fmtInt(data.bronze.records_read)}</b>, inserted <b>${fmtInt(data.bronze.records_inserted)}</b>, skipped unchanged files <b>${data.bronze.files_skipped_unchanged.length}</b><br>` +
    `Silver: loaded <b>${fmtInt(data.silver.records_loaded)}</b>, quarantined invalid <b>${fmtInt(data.silver.records_rejected)}</b><br>` +
    `Gold: orders=<b>${fmtInt(data.gold_counts['gold.fact_orders']||0)}</b>, items=<b>${fmtInt(data.gold_counts['gold.fact_order_items']||0)}</b>, customers=<b>${fmtInt(data.gold_counts['gold.dim_customers']||0)}</b><br>` +
    `Data Quality: <b>${data.data_quality.passed} / ${data.data_quality.total_checks}</b> checks PASSED`;
}

async function loadData() {
  const ico = document.getElementById('ico-refresh');
  ico.classList.add('spin');
  try {
    const [resD, resU] = await Promise.all([fetch('/api/dashboard'), fetch('/api/upload/status')]);
    const data = await resD.json();
    const udata = await resU.json();
    if (!resD.ok) throw new Error(data.error || 'Failed to load dashboard');
    renderDashboard(data);
    if (resU.ok) renderUploadStatus(udata);
  } catch (e) {
    showToast('Error: ' + e.message, 'err');
  } finally {
    setTimeout(() => ico.classList.remove('spin'), 320);
  }
}

async function triggerPipeline(fullReload, explicitMode) {
  const btns = ['btn-run-etl', 'btn-full-reload', 'btn-run-uploaded'].map(id => document.getElementById(id));
  btns.forEach(b => b.disabled = true);
  showToast(fullReload ? 'Running full reload ETL…' : 'Running incremental ETL…', 'info');
  try {
    const q = new URLSearchParams({ full: fullReload ? '1' : '0' });
    if (explicitMode) q.set('mode', explicitMode);
    const res = await fetch('/api/run?' + q.toString(), { method: 'POST' });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || 'Pipeline failed');
    const box = document.getElementById('upload-result');
    box.innerHTML = formatRunSummary(data);
    box.classList.add('show');
    showToast(`${data.batch_id} SUCCESS · DQ ${data.data_quality.passed}/${data.data_quality.total_checks}`, 'ok');
    await loadData();
  } catch (e) {
    showToast('Pipeline Error: ' + e.message, 'err');
  } finally {
    btns[0].disabled = btns[1].disabled = false;
    await loadData();
  }
}

function setPendingFiles(fileList) {
  pendingFiles = Array.from(fileList || []);
  const el = document.getElementById('selected-files');
  if (!pendingFiles.length) {
    el.textContent = '';
    document.getElementById('btn-upload').disabled = true;
    return;
  }
  el.innerHTML = `Selected <b>${pendingFiles.length}</b> file(s): ` + pendingFiles.map(f => `<code>${esc(f.name)}</code> (${fmtBytes(f.size)})`).join(', ');
  document.getElementById('btn-upload').disabled = false;
}

function readFileAsBase64(file) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => {
      const s = String(reader.result || '');
      const idx = s.indexOf(',');
      resolve(idx >= 0 ? s.slice(idx + 1) : s);
    };
    reader.onerror = () => reject(new Error('Failed to read ' + file.name));
    reader.readAsDataURL(file);
  });
}

async function uploadSelectedFiles() {
  if (!pendingFiles.length) return;
  const btn = document.getElementById('btn-upload');
  btn.disabled = true;
  showToast(`Uploading & validating ${pendingFiles.length} CSV file(s)…`, 'info');
  try {
    const filesPayload = [];
    for (const f of pendingFiles) {
      filesPayload.push({ filename: f.name, content_b64: await readFileAsBase64(f) });
    }
    const autoRun = document.getElementById('chk-auto-run').checked;
    const res = await fetch('/api/upload', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ files: filesPayload, auto_run: autoRun }),
    });
    const out = await res.json();
    if (!res.ok) throw new Error(out.error || 'Upload failed');

    const parts = [];
    if (out.saved && out.saved.length) {
      parts.push(`<span class="badge ok">SAVED ${out.saved.length}</span> ` + out.saved.map(x => `<code>${esc(x.filename)}</code> (${fmtInt(x.row_count)} rows)`).join(', '));
    }
    if (out.rejected && out.rejected.length) {
      parts.push(`<span class="badge err">REJECTED ${out.rejected.length}</span> ` + out.rejected.map(x => `<code>${esc(x.filename)}</code>: ${esc(x.error)}`).join(' | '));
    }
    if (out.pipeline_summary) {
      parts.push('<hr style="border-color:rgba(148,163,209,.2);margin:10px 0">' + formatRunSummary(out.pipeline_summary));
      showToast(`Uploaded & Pipeline SUCCESS (${out.pipeline_summary.batch_id})`, 'ok');
    } else if (out.pipeline_error) {
      parts.push(`<span class="badge err">PIPELINE ERROR</span> ${esc(out.pipeline_error)}`);
      showToast('Pipeline failed: ' + out.pipeline_error, 'err');
    } else {
      showToast(`Saved ${out.saved.length} file(s), rejected ${out.rejected.length}.`, out.rejected.length ? 'err' : 'ok');
    }
    const box = document.getElementById('upload-result');
    box.innerHTML = parts.join('<br>');
    box.classList.add('show');

    pendingFiles = [];
    document.getElementById('file-input').value = '';
    setPendingFiles([]);
    await loadData();
  } catch (e) {
    showToast('Upload Error: ' + e.message, 'err');
  } finally {
    btn.disabled = !pendingFiles.length;
  }
}

document.querySelectorAll('#tabs button').forEach(btn => {
  btn.addEventListener('click', () => switchTab(btn.dataset.tab));
});
document.getElementById('btn-refresh').addEventListener('click', loadData);
document.getElementById('btn-run-etl').addEventListener('click', () => triggerPipeline(false));
document.getElementById('btn-full-reload').addEventListener('click', () => triggerPipeline(true));
document.getElementById('btn-run-uploaded').addEventListener('click', () => triggerPipeline(false, 'uploaded'));
document.getElementById('btn-upload').addEventListener('click', uploadSelectedFiles);
document.getElementById('btn-clear-upload').addEventListener('click', async () => {
  if (!confirm('Delete all uploaded CSV files and reset the isolated uploaded warehouse database? (Demo data is NOT affected.)')) return;
  const res = await fetch('/api/upload/clear', { method: 'POST' });
  const data = await res.json();
  document.getElementById('upload-result').classList.remove('show');
  showToast(`Cleared ${data.removed_csv_files} CSV(s) and ${data.removed_db_files} DB file(s).`, 'ok');
  await loadData();
});
document.getElementById('mode-select').addEventListener('change', async (e) => {
  const res = await fetch('/api/mode', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ mode: e.target.value }),
  });
  if (res.ok) {
    showToast('Switched view to: ' + e.target.value, 'info');
    await loadData();
  }
});

const dz = document.getElementById('dropzone');
const fi = document.getElementById('file-input');
dz.addEventListener('click', () => fi.click());
fi.addEventListener('change', (e) => setPendingFiles(e.target.files));
dz.addEventListener('dragover', (e) => { e.preventDefault(); dz.classList.add('dragover'); });
dz.addEventListener('dragleave', () => dz.classList.remove('dragover'));
dz.addEventListener('drop', (e) => {
  e.preventDefault(); dz.classList.remove('dragover');
  setPendingFiles(e.dataTransfer.files);
});

loadData();
</script>
</body>
</html>
"""


class DashboardHandler(BaseHTTPRequestHandler):
    backend: str = "sqlite"
    active_mode: str = "sample"

    def log_message(self, format: str, *args: Any) -> None:
        print(f"[dashboard] {self.address_string()} - {format % args}")

    def _send_json(self, code: int, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length < 0 or length > _MAX_JSON_PAYLOAD_BYTES:
            raise ValueError("Payload size exceeds allowed limit.")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Expected JSON object body.")
        return parsed

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path in {"/", "/index.html"}:
            body = _HTML_PAGE.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if parsed.path == "/api/health":
            self._send_json(200, {"status": "ok", "backend": self.backend, "mode": DashboardHandler.active_mode})
            return
        if parsed.path == "/api/dashboard":
            try:
                qs = urllib.parse.parse_qs(parsed.query)
                mode = qs.get("mode", [DashboardHandler.active_mode])[0]
                if mode not in {"sample", "uploaded"}:
                    mode = DashboardHandler.active_mode
                self._send_json(200, _query_dashboard_data(self.backend, mode))
            except Exception as exc:
                self._send_json(500, {"error": html.escape(str(exc))})
            return
        if parsed.path == "/api/upload/status":
            cfg = _settings_for_mode(self.backend, "uploaded")
            self._send_json(200, get_upload_status(cfg.uploaded_dir))
            return
        if parsed.path == "/api/sample-file":
            qs = urllib.parse.parse_qs(parsed.query)
            fname = qs.get("name", [""])[0]
            allowed = get_allowed_files()
            if fname not in allowed:
                self._send_json(400, {"error": "Invalid sample filename requested."})
                return
            sample_cfg = _settings_for_mode(self.backend, "sample")
            fp = sample_cfg.sample_dir / fname
            if not fp.is_file():
                self._send_json(404, {"error": "Sample file not generated yet."})
                return
            data = fp.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", f'attachment; filename="{fname}"')
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        self._send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)

        if parsed.path == "/api/mode":
            try:
                payload = self._read_json_body()
                mode = str(payload.get("mode", "sample"))
                if mode not in {"sample", "uploaded"}:
                    self._send_json(400, {"error": "Mode must be 'sample' or 'uploaded'."})
                    return
                DashboardHandler.active_mode = mode
                self._send_json(200, {"mode": mode})
            except Exception as exc:
                self._send_json(400, {"error": str(exc)})
            return

        if parsed.path == "/api/upload/clear":
            if not _PIPELINE_LOCK.acquire(blocking=False):
                self._send_json(409, {"error": "Pipeline is currently running; try again shortly."})
                return
            try:
                cfg = _settings_for_mode(self.backend, "uploaded")
                dw_dir = cfg.sqlite_data_dir if cfg.db_backend == "sqlite" else None
                res = clear_uploaded_workspace(cfg.uploaded_dir, dw_dir)
                self._send_json(200, res)
            finally:
                _PIPELINE_LOCK.release()
            return

        if parsed.path == "/api/upload":
            try:
                payload = self._read_json_body()
                files = payload.get("files", [])
                auto_run = bool(payload.get("auto_run", True))
                if not isinstance(files, list) or not files:
                    self._send_json(400, {"error": "No files provided."})
                    return

                cfg = _settings_for_mode(self.backend, "uploaded")
                saved = []
                rejected = []
                for entry in files:
                    fname = str(entry.get("filename", ""))
                    b64 = entry.get("content_b64", "")
                    try:
                        raw_bytes = base64.b64decode(b64, validate=False)
                    except Exception:
                        rejected.append({"filename": fname, "accepted": False, "error": "Invalid base64 encoding."})
                        continue
                    outcome = validate_and_save_upload(cfg.uploaded_dir, fname, raw_bytes)
                    if outcome.accepted:
                        saved.append(outcome.__dict__)
                    else:
                        rejected.append(outcome.__dict__)

                status = get_upload_status(cfg.uploaded_dir)
                response: Dict[str, Any] = {
                    "saved": saved,
                    "rejected": rejected,
                    "upload_status": status,
                    "pipeline_summary": None,
                    "pipeline_error": None,
                }

                if auto_run and status["ready_to_run"] and saved:
                    if not _PIPELINE_LOCK.acquire(blocking=False):
                        response["pipeline_error"] = "Pipeline is already running."
                    else:
                        try:
                            summary = run_pipeline(settings=cfg, incremental=True, build_gold=True)
                            response["pipeline_summary"] = summary
                            DashboardHandler.active_mode = "uploaded"
                        except Exception as exc:
                            response["pipeline_error"] = str(exc)
                        finally:
                            _PIPELINE_LOCK.release()

                self._send_json(200, response)
            except Exception as exc:
                self._send_json(400, {"error": str(exc)})
            return

        if parsed.path in {"/api/run", "/api/upload/run"}:
            if not _PIPELINE_LOCK.acquire(blocking=False):
                self._send_json(409, {"error": "Pipeline is already running."})
                return
            try:
                qs = urllib.parse.parse_qs(parsed.query)
                full_reload = qs.get("full", ["0"])[0] == "1"
                mode = "uploaded" if parsed.path == "/api/upload/run" else qs.get("mode", [DashboardHandler.active_mode])[0]
                if mode not in {"sample", "uploaded"}:
                    mode = DashboardHandler.active_mode

                cfg = _settings_for_mode(self.backend, mode)
                if mode == "sample" and not (cfg.active_source_dir / "olist_orders_dataset.csv").is_file():
                    generate_sample_dataset(cfg.active_source_dir)
                summary = run_pipeline(settings=cfg, incremental=not full_reload, build_gold=True)
                DashboardHandler.active_mode = mode
                self._send_json(200, summary)
            except Exception as exc:
                self._send_json(500, {"error": str(exc)})
            finally:
                _PIPELINE_LOCK.release()
            return

        self._send_json(404, {"error": "Not found"})


def main() -> None:
    parser = argparse.ArgumentParser(description="Start local interactive dashboard UI.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    parser.add_argument("--backend", choices=["sqlite", "postgres"], default="sqlite")
    args = parser.parse_args()

    cfg = _settings_for_mode(args.backend, "sample")
    if args.backend == "sqlite" and not (cfg.sqlite_data_dir / "gold.db").is_file():
        if not (cfg.active_source_dir / "olist_orders_dataset.csv").is_file():
            generate_sample_dataset(cfg.active_source_dir)
        run_pipeline(settings=cfg)

    DashboardHandler.backend = args.backend
    DashboardHandler.active_mode = "sample"
    server = ThreadingHTTPServer((args.host, args.port), DashboardHandler)
    print(f"Serving E-Commerce Data Engineering Platform UI at http://{args.host}:{args.port} (backend={args.backend})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down server...")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
