-- ============================================================================
-- BRONZE SCHEMA (PostgreSQL 16)
-- Stores raw ingested CSV records with full audit metadata.
-- All source columns are stored as TEXT to preserve original payloads losslessly.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.raw_customers (
    _row_id BIGSERIAL PRIMARY KEY,
    customer_id TEXT,
    customer_unique_id TEXT,
    customer_zip_code_prefix TEXT,
    customer_city TEXT,
    customer_state TEXT,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_customers_hash ON bronze.raw_customers (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_customers_batch ON bronze.raw_customers (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_orders (
    _row_id BIGSERIAL PRIMARY KEY,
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
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_orders_hash ON bronze.raw_orders (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_orders_batch ON bronze.raw_orders (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_order_items (
    _row_id BIGSERIAL PRIMARY KEY,
    order_id TEXT,
    order_item_id TEXT,
    product_id TEXT,
    seller_id TEXT,
    shipping_limit_date TEXT,
    price TEXT,
    freight_value TEXT,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_order_items_hash ON bronze.raw_order_items (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_order_items_batch ON bronze.raw_order_items (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_payments (
    _row_id BIGSERIAL PRIMARY KEY,
    order_id TEXT,
    payment_sequential TEXT,
    payment_type TEXT,
    payment_installments TEXT,
    payment_value TEXT,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_payments_hash ON bronze.raw_payments (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_payments_batch ON bronze.raw_payments (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_reviews (
    _row_id BIGSERIAL PRIMARY KEY,
    review_id TEXT,
    order_id TEXT,
    review_score TEXT,
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TEXT,
    review_answer_timestamp TEXT,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_reviews_hash ON bronze.raw_reviews (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_reviews_batch ON bronze.raw_reviews (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_products (
    _row_id BIGSERIAL PRIMARY KEY,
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
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_products_hash ON bronze.raw_products (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_products_batch ON bronze.raw_products (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_sellers (
    _row_id BIGSERIAL PRIMARY KEY,
    seller_id TEXT,
    seller_zip_code_prefix TEXT,
    seller_city TEXT,
    seller_state TEXT,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_sellers_hash ON bronze.raw_sellers (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_sellers_batch ON bronze.raw_sellers (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_geolocation (
    _row_id BIGSERIAL PRIMARY KEY,
    geolocation_zip_code_prefix TEXT,
    geolocation_lat TEXT,
    geolocation_lng TEXT,
    geolocation_city TEXT,
    geolocation_state TEXT,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_geolocation_hash ON bronze.raw_geolocation (_row_hash);
CREATE INDEX IF NOT EXISTS idx_bronze_geolocation_batch ON bronze.raw_geolocation (_batch_id);

CREATE TABLE IF NOT EXISTS bronze.raw_category_translation (
    _row_id BIGSERIAL PRIMARY KEY,
    product_category_name TEXT,
    product_category_name_english TEXT,
    _batch_id TEXT NOT NULL,
    _source_file TEXT NOT NULL,
    _ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _row_hash TEXT NOT NULL,
    _is_synthetic BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_bronze_cat_trans_hash ON bronze.raw_category_translation (_row_hash);
