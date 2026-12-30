"""Dual-backend database adapter (PostgreSQL 16 + local SQLite 3 fallback).

In production/Docker (`DB_BACKEND=postgres`), uses psycopg2/SQLAlchemy against
PostgreSQL 16 with `bronze`, `silver`, `gold`, and `audit` schemas.

In offline laptop environments without Docker (`DB_BACKEND=sqlite`), attaches
four SQLite database files as `bronze`, `silver`, `gold`, and `audit` schemas
so identical schema-qualified SQL runs genuinely without any mock objects.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, List, Optional, Sequence, Tuple

from config.settings import Settings
from ingestion.exceptions import DatabaseConnectionError

SCHEMAS = ("bronze", "silver", "gold", "audit")


class DatabaseAdapter:
    """Unified parameterized SQL interface over PostgreSQL or attached-schema SQLite."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.backend = settings.db_backend
        self._pg_conn: Any = None
        self._sqlite_conn: Optional[sqlite3.Connection] = None

    def connect(self) -> None:
        if self.backend == "postgres":
            try:
                import psycopg2  # type: ignore

                self._pg_conn = psycopg2.connect(
                    host=self.settings.pg_host,
                    port=self.settings.pg_port,
                    dbname=self.settings.pg_db,
                    user=self.settings.pg_user,
                    password=self.settings.pg_password,
                )
                self._pg_conn.autocommit = False
            except Exception as exc:
                raise DatabaseConnectionError(f"Failed to connect to PostgreSQL: {exc}") from exc
        else:
            try:
                data_dir: Path = self.settings.sqlite_data_dir
                data_dir.mkdir(parents=True, exist_ok=True)
                main_db = data_dir / "warehouse_main.db"
                conn = sqlite3.connect(str(main_db), isolation_level=None)
                conn.row_factory = sqlite3.Row
                conn.execute("PRAGMA foreign_keys = ON;")
                conn.execute("PRAGMA journal_mode = WAL;")
                for schema in SCHEMAS:
                    schema_path = (data_dir / f"{schema}.db").as_posix()
                    conn.execute(f"ATTACH DATABASE '{schema_path}' AS {schema};")
                self._sqlite_conn = conn
            except Exception as exc:
                raise DatabaseConnectionError(f"Failed to initialize SQLite warehouse: {exc}") from exc

    def close(self) -> None:
        if self._pg_conn is not None:
            try:
                self._pg_conn.close()
            finally:
                self._pg_conn = None
        if self._sqlite_conn is not None:
            try:
                self._sqlite_conn.close()
            finally:
                self._sqlite_conn = None

    def __enter__(self) -> "DatabaseAdapter":
        self.connect()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    @property
    def conn(self) -> Any:
        if self.backend == "postgres":
            if self._pg_conn is None:
                raise DatabaseConnectionError("PostgreSQL connection is not open.")
            return self._pg_conn
        if self._sqlite_conn is None:
            raise DatabaseConnectionError("SQLite connection is not open.")
        return self._sqlite_conn

    @property
    def ph(self) -> str:
        """Parameter placeholder for current DBAPI driver."""
        return "%s" if self.backend == "postgres" else "?"

    def adapt_sql(self, sql: str) -> str:
        """Convert `%s` placeholders to `?` when executing on SQLite."""
        return sql if self.backend == "postgres" else sql.replace("%s", "?")

    @contextmanager
    def transaction(self) -> Iterator[None]:
        if self.backend == "postgres":
            try:
                yield
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise
        else:
            self.conn.execute("BEGIN;")
            try:
                yield
                self.conn.execute("COMMIT;")
            except Exception:
                self.conn.execute("ROLLBACK;")
                raise

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        adapted = self.adapt_sql(sql)
        if self.backend == "postgres":
            with self.conn.cursor() as cur:
                cur.execute(adapted, params)
                return cur.rowcount
        cur = self.conn.execute(adapted, tuple(params))
        return cur.rowcount

    def executemany(self, sql: str, rows: Sequence[Sequence[Any]]) -> int:
        if not rows:
            return 0
        adapted = self.adapt_sql(sql)
        if self.backend == "postgres":
            with self.conn.cursor() as cur:
                cur.executemany(adapted, rows)
                return cur.rowcount
        cur = self.conn.executemany(adapted, [tuple(r) for r in rows])
        return cur.rowcount

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> List[Tuple[Any, ...]]:
        adapted = self.adapt_sql(sql)
        if self.backend == "postgres":
            with self.conn.cursor() as cur:
                cur.execute(adapted, params)
                return list(cur.fetchall())
        cur = self.conn.execute(adapted, tuple(params))
        return [tuple(r) for r in cur.fetchall()]

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> Optional[Tuple[Any, ...]]:
        adapted = self.adapt_sql(sql)
        if self.backend == "postgres":
            with self.conn.cursor() as cur:
                cur.execute(adapted, params)
                row = cur.fetchone()
                return tuple(row) if row is not None else None
        cur = self.conn.execute(adapted, tuple(params))
        row = cur.fetchone()
        return tuple(row) if row is not None else None

    def fetchall_dicts(self, sql: str, params: Sequence[Any] = ()) -> List[dict[str, Any]]:
        adapted = self.adapt_sql(sql)
        if self.backend == "postgres":
            with self.conn.cursor() as cur:
                cur.execute(adapted, params)
                cols = [d[0] for d in cur.description]
                return [dict(zip(cols, r)) for r in cur.fetchall()]
        cur = self.conn.execute(adapted, tuple(params))
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    def initialize_schemas(self, schema_sql_dir: Path | None = None) -> None:
        """Create bronze, silver, gold, and audit tables idempotently."""
        if self.backend == "postgres":
            sql_dir = schema_sql_dir or (Path(__file__).resolve().parent.parent.parent / "database" / "schemas")
            with self.transaction():
                for sql_file in sorted(sql_dir.glob("*.sql")):
                    content = sql_file.read_text(encoding="utf-8")
                    with self.conn.cursor() as cur:
                        cur.execute(content)
            return

        # SQLite-compatible DDL preserving identical schema/table/column names.
        for stmt in _SQLITE_DDL_STATEMENTS:
            self.conn.execute(stmt)


_SQLITE_DDL_STATEMENTS: List[str] = [
    # --- AUDIT ---
    """CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
        batch_id TEXT PRIMARY KEY,
        started_at TEXT NOT NULL,
        finished_at TEXT,
        status TEXT NOT NULL,
        data_source_mode TEXT NOT NULL,
        is_synthetic INTEGER NOT NULL DEFAULT 0,
        records_read INTEGER NOT NULL DEFAULT 0,
        records_loaded_bronze INTEGER NOT NULL DEFAULT 0,
        records_skipped_existing INTEGER NOT NULL DEFAULT 0,
        records_loaded_silver INTEGER NOT NULL DEFAULT 0,
        records_rejected INTEGER NOT NULL DEFAULT 0,
        error_message TEXT
    );""",
    """CREATE TABLE IF NOT EXISTS audit.ingestion_watermarks (
        dataset_name TEXT PRIMARY KEY,
        source_file TEXT NOT NULL,
        file_sha256 TEXT NOT NULL,
        last_batch_id TEXT NOT NULL,
        last_row_count INTEGER NOT NULL DEFAULT 0,
        last_ingested_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS audit.data_quality_results (
        check_id INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_id TEXT NOT NULL,
        layer TEXT NOT NULL,
        table_name TEXT NOT NULL,
        check_name TEXT NOT NULL,
        status TEXT NOT NULL,
        failed_count INTEGER NOT NULL DEFAULT 0,
        details TEXT,
        checked_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS audit.rejected_records (
        reject_id INTEGER PRIMARY KEY AUTOINCREMENT,
        batch_id TEXT NOT NULL,
        stage TEXT NOT NULL,
        table_name TEXT NOT NULL,
        rejection_reason TEXT NOT NULL,
        raw_record_json TEXT NOT NULL,
        rejected_at TEXT NOT NULL
    );""",
    # --- BRONZE ---
    """CREATE TABLE IF NOT EXISTS bronze.raw_customers (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        customer_id TEXT,
        customer_unique_id TEXT,
        customer_zip_code_prefix TEXT,
        customer_city TEXT,
        customer_state TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_orders (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT,
        customer_id TEXT,
        order_status TEXT,
        order_purchase_timestamp TEXT,
        order_approved_at TEXT,
        order_delivered_carrier_date TEXT,
        order_delivered_customer_date TEXT,
        order_estimated_delivery_date TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_order_items (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT,
        order_item_id TEXT,
        product_id TEXT,
        seller_id TEXT,
        shipping_limit_date TEXT,
        price TEXT,
        freight_value TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_payments (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        order_id TEXT,
        payment_sequential TEXT,
        payment_type TEXT,
        payment_installments TEXT,
        payment_value TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_reviews (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        review_id TEXT,
        order_id TEXT,
        review_score TEXT,
        review_comment_title TEXT,
        review_comment_message TEXT,
        review_creation_date TEXT,
        review_answer_timestamp TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_products (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        product_id TEXT,
        product_category_name TEXT,
        product_name_lenght TEXT,
        product_description_lenght TEXT,
        product_photos_qty TEXT,
        product_weight_g TEXT,
        product_length_cm TEXT,
        product_height_cm TEXT,
        product_width_cm TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_sellers (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        seller_id TEXT,
        seller_zip_code_prefix TEXT,
        seller_city TEXT,
        seller_state TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_geolocation (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        geolocation_zip_code_prefix TEXT,
        geolocation_lat TEXT,
        geolocation_lng TEXT,
        geolocation_city TEXT,
        geolocation_state TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS bronze.raw_category_translation (
        _row_id INTEGER PRIMARY KEY AUTOINCREMENT,
        product_category_name TEXT,
        product_category_name_english TEXT,
        _batch_id TEXT NOT NULL,
        _source_file TEXT NOT NULL,
        _ingested_at TEXT NOT NULL,
        _row_hash TEXT NOT NULL UNIQUE,
        _is_synthetic INTEGER NOT NULL DEFAULT 0
    );""",
    # --- SILVER ---
    """CREATE TABLE IF NOT EXISTS silver.category_translation (
        product_category_name TEXT PRIMARY KEY,
        product_category_name_english TEXT NOT NULL,
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS silver.geolocation (
        zip_code_prefix TEXT PRIMARY KEY,
        avg_latitude REAL NOT NULL,
        avg_longitude REAL NOT NULL,
        city TEXT NOT NULL,
        state TEXT NOT NULL,
        sample_count INTEGER NOT NULL DEFAULT 1,
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS silver.customers (
        customer_id TEXT PRIMARY KEY,
        customer_unique_id TEXT NOT NULL,
        customer_zip_code_prefix TEXT NOT NULL,
        customer_city TEXT NOT NULL,
        customer_state TEXT NOT NULL,
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS silver.sellers (
        seller_id TEXT PRIMARY KEY,
        seller_zip_code_prefix TEXT NOT NULL,
        seller_city TEXT NOT NULL,
        seller_state TEXT NOT NULL,
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS silver.products (
        product_id TEXT PRIMARY KEY,
        product_category_name TEXT NOT NULL DEFAULT 'unknown',
        product_category_name_english TEXT NOT NULL DEFAULT 'unknown',
        product_name_length INTEGER,
        product_description_length INTEGER,
        product_photos_qty INTEGER,
        product_weight_g REAL,
        product_length_cm REAL,
        product_height_cm REAL,
        product_width_cm REAL,
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS silver.orders (
        order_id TEXT PRIMARY KEY,
        customer_id TEXT NOT NULL,
        order_status TEXT NOT NULL,
        order_purchase_timestamp TEXT NOT NULL,
        order_approved_at TEXT,
        order_delivered_carrier_date TEXT,
        order_delivered_customer_date TEXT,
        order_estimated_delivery_date TEXT,
        delivery_time_days REAL,
        is_late_delivery INTEGER NOT NULL DEFAULT 0,
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS silver.order_items (
        order_id TEXT NOT NULL,
        order_item_id INTEGER NOT NULL,
        product_id TEXT NOT NULL,
        seller_id TEXT NOT NULL,
        shipping_limit_date TEXT,
        price REAL NOT NULL CHECK (price >= 0),
        freight_value REAL NOT NULL CHECK (freight_value >= 0),
        total_item_value REAL NOT NULL CHECK (total_item_value >= 0),
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL,
        PRIMARY KEY (order_id, order_item_id)
    );""",
    """CREATE TABLE IF NOT EXISTS silver.payments (
        order_id TEXT NOT NULL,
        payment_sequential INTEGER NOT NULL,
        payment_type TEXT NOT NULL,
        payment_installments INTEGER NOT NULL CHECK (payment_installments >= 0),
        payment_value REAL NOT NULL CHECK (payment_value >= 0),
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL,
        PRIMARY KEY (order_id, payment_sequential)
    );""",
    """CREATE TABLE IF NOT EXISTS silver.reviews (
        review_id TEXT NOT NULL,
        order_id TEXT NOT NULL,
        review_score INTEGER NOT NULL CHECK (review_score BETWEEN 1 AND 5),
        review_comment_title TEXT,
        review_comment_message TEXT,
        review_creation_date TEXT,
        review_answer_timestamp TEXT,
        _batch_id TEXT NOT NULL,
        _updated_at TEXT NOT NULL,
        PRIMARY KEY (review_id, order_id)
    );""",
    # --- GOLD ---
    """CREATE TABLE IF NOT EXISTS gold.dim_geolocation (
        zip_code_prefix TEXT PRIMARY KEY,
        city TEXT NOT NULL,
        state TEXT NOT NULL,
        latitude REAL NOT NULL,
        longitude REAL NOT NULL,
        sample_count INTEGER NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS gold.dim_date (
        date_key INTEGER PRIMARY KEY,
        full_date TEXT NOT NULL UNIQUE,
        year INTEGER NOT NULL,
        quarter INTEGER NOT NULL,
        month INTEGER NOT NULL,
        month_name TEXT NOT NULL,
        year_month TEXT NOT NULL,
        day INTEGER NOT NULL,
        day_of_week INTEGER NOT NULL,
        day_name TEXT NOT NULL,
        is_weekend INTEGER NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS gold.dim_customers (
        customer_id TEXT PRIMARY KEY,
        customer_unique_id TEXT NOT NULL,
        zip_code_prefix TEXT NOT NULL,
        city TEXT NOT NULL,
        state TEXT NOT NULL,
        total_orders INTEGER NOT NULL DEFAULT 0,
        is_repeat_customer INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS gold.dim_products (
        product_id TEXT PRIMARY KEY,
        category_name_pt TEXT NOT NULL,
        category_name_en TEXT NOT NULL,
        product_weight_g REAL,
        product_length_cm REAL,
        product_height_cm REAL,
        product_width_cm REAL,
        product_volume_cm3 REAL,
        product_photos_qty INTEGER
    );""",
    """CREATE TABLE IF NOT EXISTS gold.dim_sellers (
        seller_id TEXT PRIMARY KEY,
        zip_code_prefix TEXT NOT NULL,
        city TEXT NOT NULL,
        state TEXT NOT NULL
    );""",
    """CREATE TABLE IF NOT EXISTS gold.fact_orders (
        order_id TEXT PRIMARY KEY,
        customer_id TEXT NOT NULL,
        purchase_date_key INTEGER NOT NULL,
        order_status TEXT NOT NULL,
        order_purchase_timestamp TEXT NOT NULL,
        order_approved_at TEXT,
        order_delivered_carrier_date TEXT,
        order_delivered_customer_date TEXT,
        order_estimated_delivery_date TEXT,
        item_count INTEGER NOT NULL DEFAULT 0,
        items_revenue REAL NOT NULL DEFAULT 0,
        freight_total REAL NOT NULL DEFAULT 0,
        order_total_value REAL NOT NULL DEFAULT 0,
        payment_total REAL NOT NULL DEFAULT 0,
        delivery_time_days REAL,
        is_delivered INTEGER NOT NULL DEFAULT 0,
        is_late_delivery INTEGER NOT NULL DEFAULT 0
    );""",
    """CREATE TABLE IF NOT EXISTS gold.fact_order_items (
        order_id TEXT NOT NULL,
        order_item_id INTEGER NOT NULL,
        product_id TEXT NOT NULL,
        seller_id TEXT NOT NULL,
        customer_id TEXT NOT NULL,
        purchase_date_key INTEGER NOT NULL,
        price REAL NOT NULL,
        freight_value REAL NOT NULL,
        total_item_value REAL NOT NULL,
        PRIMARY KEY (order_id, order_item_id)
    );""",
    """CREATE TABLE IF NOT EXISTS gold.fact_payments (
        order_id TEXT NOT NULL,
        payment_sequential INTEGER NOT NULL,
        customer_id TEXT NOT NULL,
        purchase_date_key INTEGER NOT NULL,
        payment_type TEXT NOT NULL,
        payment_installments INTEGER NOT NULL,
        payment_value REAL NOT NULL,
        PRIMARY KEY (order_id, payment_sequential)
    );""",
    """CREATE TABLE IF NOT EXISTS gold.fact_reviews (
        review_id TEXT NOT NULL,
        order_id TEXT NOT NULL,
        customer_id TEXT NOT NULL,
        review_date_key INTEGER,
        review_score INTEGER NOT NULL,
        has_comment INTEGER NOT NULL DEFAULT 0,
        review_creation_date TEXT,
        review_answer_timestamp TEXT,
        PRIMARY KEY (review_id, order_id)
    );""",
]
