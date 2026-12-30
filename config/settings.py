"""Centralized configuration loaded from environment variables and YAML.

Supports both PostgreSQL 16 (production/Docker) and local SQLite 3
(lightweight offline development/testing) without hardcoding credentials.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List

BASE_DIR = Path(__file__).resolve().parent.parent


def _load_dotenv_file(env_path: Path) -> None:
    """Load simple KEY=VALUE entries from a .env file without overriding os.environ."""
    if not env_path.is_file():
        return
    try:
        from dotenv import load_dotenv  # type: ignore

        load_dotenv(dotenv_path=env_path, override=False)
        return
    except ImportError:
        pass

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        os.environ.setdefault(key, value)


_load_dotenv_file(BASE_DIR / ".env")


# Default dataset metadata so the platform works even if PyYAML is not installed.
_DEFAULT_DATASETS: Dict[str, Dict[str, Any]] = {
    "customers": {
        "filename": "olist_customers_dataset.csv",
        "primary_key": ["customer_id"],
        "required_columns": [
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ],
    },
    "orders": {
        "filename": "olist_orders_dataset.csv",
        "primary_key": ["order_id"],
        "required_columns": [
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    },
    "order_items": {
        "filename": "olist_order_items_dataset.csv",
        "primary_key": ["order_id", "order_item_id"],
        "required_columns": [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ],
    },
    "order_payments": {
        "filename": "olist_order_payments_dataset.csv",
        "primary_key": ["order_id", "payment_sequential"],
        "required_columns": [
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ],
    },
    "order_reviews": {
        "filename": "olist_order_reviews_dataset.csv",
        "primary_key": ["review_id", "order_id"],
        "required_columns": [
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ],
    },
    "products": {
        "filename": "olist_products_dataset.csv",
        "primary_key": ["product_id"],
        "required_columns": [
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
    },
    "sellers": {
        "filename": "olist_sellers_dataset.csv",
        "primary_key": ["seller_id"],
        "required_columns": [
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ],
    },
    "geolocation": {
        "filename": "olist_geolocation_dataset.csv",
        "primary_key": [],
        "required_columns": [
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ],
    },
    "category_translation": {
        "filename": "product_category_name_translation.csv",
        "primary_key": ["product_category_name"],
        "required_columns": [
            "product_category_name",
            "product_category_name_english",
        ],
    },
}

VALID_ORDER_STATUSES: List[str] = [
    "created",
    "approved",
    "invoiced",
    "processing",
    "shipped",
    "delivered",
    "unavailable",
    "canceled",
]

VALID_PAYMENT_TYPES: List[str] = [
    "credit_card",
    "boleto",
    "voucher",
    "debit_card",
    "not_defined",
]

BRAZIL_STATES: List[str] = [
    "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO",
    "MA", "MT", "MS", "MG", "PA", "PB", "PR", "PE", "PI",
    "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
]


def load_pipeline_yaml(config_path: Path | None = None) -> Dict[str, Any]:
    """Load pipeline_config.yaml using PyYAML when installed, else defaults."""
    path = config_path or (BASE_DIR / "config" / "pipeline_config.yaml")
    if path.is_file():
        try:
            import yaml  # type: ignore

            with path.open("r", encoding="utf-8") as handle:
                parsed = yaml.safe_load(handle)
                if isinstance(parsed, dict):
                    return parsed
        except ImportError:
            pass
    return {
        "datasets": {"expected_files": _DEFAULT_DATASETS},
        "etl": {
            "batch_size": 5000,
            "valid_order_statuses": VALID_ORDER_STATUSES,
            "valid_payment_types": VALID_PAYMENT_TYPES,
            "brazil_states": BRAZIL_STATES,
        },
    }


def _resolve_path(env_key: str, default_rel: str) -> Path:
    raw = os.getenv(env_key, default_rel)
    path = Path(raw)
    return path if path.is_absolute() else (BASE_DIR / path).resolve()


@dataclass(frozen=True)
class Settings:
    """Immutable runtime settings derived from environment variables."""

    db_backend: str = field(default_factory=lambda: os.getenv("DB_BACKEND", "postgres").strip().lower())
    pg_host: str = field(default_factory=lambda: os.getenv("POSTGRES_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(os.getenv("POSTGRES_PORT", "5432")))
    pg_db: str = field(default_factory=lambda: os.getenv("POSTGRES_DW_DB", "ecommerce_dw"))
    pg_user: str = field(default_factory=lambda: os.getenv("POSTGRES_DW_USER", "etl_user"))
    pg_password: str = field(default_factory=lambda: os.getenv("POSTGRES_DW_PASSWORD", ""))

    sqlite_data_dir: Path = field(default_factory=lambda: _resolve_path("SQLITE_DATA_DIR", "data/local_dw"))

    data_source_mode: str = field(default_factory=lambda: os.getenv("DATA_SOURCE_MODE", "sample").strip().lower())
    raw_dir: Path = field(default_factory=lambda: _resolve_path("DATA_RAW_DIR", "data/raw"))
    sample_dir: Path = field(default_factory=lambda: _resolve_path("DATA_SAMPLE_DIR", "data/sample"))
    uploaded_dir: Path = field(default_factory=lambda: _resolve_path("DATA_UPLOADED_DIR", "data/uploaded"))
    processed_dir: Path = field(default_factory=lambda: _resolve_path("DATA_PROCESSED_DIR", "data/processed"))
    rejected_dir: Path = field(default_factory=lambda: _resolve_path("DATA_REJECTED_DIR", "data/rejected"))

    etl_batch_size: int = field(default_factory=lambda: int(os.getenv("ETL_BATCH_SIZE", "5000")))
    etl_incremental: bool = field(
        default_factory=lambda: os.getenv("ETL_INCREMENTAL", "true").strip().lower() in {"1", "true", "yes"}
    )
    log_level: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO").upper())
    log_dir: Path = field(default_factory=lambda: _resolve_path("LOG_DIR", "logs"))
    reports_dir: Path = field(default_factory=lambda: _resolve_path("REPORTS_DIR", "reports"))

    def __post_init__(self) -> None:
        if self.db_backend not in {"postgres", "sqlite"}:
            raise ValueError(f"Unsupported DB_BACKEND={self.db_backend!r}. Expected 'postgres' or 'sqlite'.")
        if self.data_source_mode not in {"raw", "sample", "uploaded"}:
            raise ValueError(
                f"Unsupported DATA_SOURCE_MODE={self.data_source_mode!r}. Expected 'raw', 'sample', or 'uploaded'."
            )
        if self.etl_batch_size < 1:
            raise ValueError("ETL_BATCH_SIZE must be >= 1.")

    @property
    def active_source_dir(self) -> Path:
        """Return strictly isolated source folder (raw vs sample vs uploaded; never mixed)."""
        if self.data_source_mode == "raw":
            return self.raw_dir
        if self.data_source_mode == "uploaded":
            return self.uploaded_dir
        return self.sample_dir

    @property
    def is_synthetic_mode(self) -> bool:
        return self.data_source_mode == "sample"

    @property
    def sqlalchemy_url(self) -> str:
        """Return SQLAlchemy connection URL without exposing credentials in logs."""
        if self.db_backend == "sqlite":
            db_path = self.sqlite_data_dir / "ecommerce_dw.db"
            return f"sqlite:///{db_path.as_posix()}"
        if not self.pg_password:
            raise ValueError(
                "POSTGRES_DW_PASSWORD environment variable is required when DB_BACKEND=postgres."
            )
        from urllib.parse import quote_plus

        encoded_pw = quote_plus(self.pg_password)
        return f"postgresql+psycopg2://{self.pg_user}:{encoded_pw}@{self.pg_host}:{self.pg_port}/{self.pg_db}"

    def safe_summary(self) -> Dict[str, Any]:
        """Return non-sensitive settings summary suitable for logging and reports."""
        return {
            "db_backend": self.db_backend,
            "pg_host": self.pg_host if self.db_backend == "postgres" else None,
            "pg_port": self.pg_port if self.db_backend == "postgres" else None,
            "pg_db": self.pg_db if self.db_backend == "postgres" else str(self.sqlite_data_dir),
            "data_source_mode": self.data_source_mode,
            "active_source_dir": str(self.active_source_dir),
            "is_synthetic_data": self.is_synthetic_mode,
            "etl_batch_size": self.etl_batch_size,
            "etl_incremental": self.etl_incremental,
        }


def get_settings(**overrides: Any) -> Settings:
    """Instantiate Settings with optional explicit overrides (useful for tests/CLI)."""
    if not overrides:
        return Settings()
    base = Settings()
    data = {k: getattr(base, k) for k in base.__dataclass_fields__}
    data.update(overrides)
    return Settings(**data)


def get_expected_datasets() -> Dict[str, Dict[str, Any]]:
    cfg = load_pipeline_yaml()
    return cfg.get("datasets", {}).get("expected_files", _DEFAULT_DATASETS)


def dump_settings_json(settings: Settings) -> str:
    return json.dumps(settings.safe_summary(), indent=2)
