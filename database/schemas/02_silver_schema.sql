-- ============================================================================
-- SILVER SCHEMA (PostgreSQL 16)
-- Cleaned, standardized, typed, deduplicated operational tables.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.category_translation (
    product_category_name VARCHAR(120) PRIMARY KEY,
    product_category_name_english VARCHAR(120) NOT NULL,
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.geolocation (
    zip_code_prefix VARCHAR(10) PRIMARY KEY,
    avg_latitude DOUBLE PRECISION NOT NULL,
    avg_longitude DOUBLE PRECISION NOT NULL,
    city VARCHAR(120) NOT NULL,
    state CHAR(2) NOT NULL,
    sample_count INTEGER NOT NULL DEFAULT 1,
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silver.customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    customer_unique_id VARCHAR(64) NOT NULL,
    customer_zip_code_prefix VARCHAR(10) NOT NULL,
    customer_city VARCHAR(120) NOT NULL,
    customer_state CHAR(2) NOT NULL,
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_customers_unique ON silver.customers (customer_unique_id);
CREATE INDEX IF NOT EXISTS idx_silver_customers_state ON silver.customers (customer_state);

CREATE TABLE IF NOT EXISTS silver.sellers (
    seller_id VARCHAR(64) PRIMARY KEY,
    seller_zip_code_prefix VARCHAR(10) NOT NULL,
    seller_city VARCHAR(120) NOT NULL,
    seller_state CHAR(2) NOT NULL,
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_sellers_state ON silver.sellers (seller_state);

CREATE TABLE IF NOT EXISTS silver.products (
    product_id VARCHAR(64) PRIMARY KEY,
    product_category_name VARCHAR(120) NOT NULL DEFAULT 'unknown',
    product_category_name_english VARCHAR(120) NOT NULL DEFAULT 'unknown',
    product_name_length INTEGER,
    product_description_length INTEGER,
    product_photos_qty INTEGER,
    product_weight_g NUMERIC(12, 2),
    product_length_cm NUMERIC(12, 2),
    product_height_cm NUMERIC(12, 2),
    product_width_cm NUMERIC(12, 2),
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_products_cat ON silver.products (product_category_name_english);

CREATE TABLE IF NOT EXISTS silver.orders (
    order_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL REFERENCES silver.customers (customer_id),
    order_status VARCHAR(32) NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    delivery_time_days NUMERIC(10, 2),
    is_late_delivery BOOLEAN NOT NULL DEFAULT FALSE,
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_silver_orders_customer ON silver.orders (customer_id);
CREATE INDEX IF NOT EXISTS idx_silver_orders_purchase ON silver.orders (order_purchase_timestamp);
CREATE INDEX IF NOT EXISTS idx_silver_orders_status ON silver.orders (order_status);

CREATE TABLE IF NOT EXISTS silver.order_items (
    order_id VARCHAR(64) NOT NULL REFERENCES silver.orders (order_id),
    order_item_id INTEGER NOT NULL,
    product_id VARCHAR(64) NOT NULL REFERENCES silver.products (product_id),
    seller_id VARCHAR(64) NOT NULL REFERENCES silver.sellers (seller_id),
    shipping_limit_date TIMESTAMP,
    price NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    freight_value NUMERIC(12, 2) NOT NULL CHECK (freight_value >= 0),
    total_item_value NUMERIC(12, 2) NOT NULL CHECK (total_item_value >= 0),
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (order_id, order_item_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_order_items_product ON silver.order_items (product_id);
CREATE INDEX IF NOT EXISTS idx_silver_order_items_seller ON silver.order_items (seller_id);

CREATE TABLE IF NOT EXISTS silver.payments (
    order_id VARCHAR(64) NOT NULL REFERENCES silver.orders (order_id),
    payment_sequential INTEGER NOT NULL,
    payment_type VARCHAR(32) NOT NULL,
    payment_installments INTEGER NOT NULL CHECK (payment_installments >= 0),
    payment_value NUMERIC(12, 2) NOT NULL CHECK (payment_value >= 0),
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (order_id, payment_sequential)
);
CREATE INDEX IF NOT EXISTS idx_silver_payments_type ON silver.payments (payment_type);

CREATE TABLE IF NOT EXISTS silver.reviews (
    review_id VARCHAR(64) NOT NULL,
    order_id VARCHAR(64) NOT NULL REFERENCES silver.orders (order_id),
    review_score INTEGER NOT NULL CHECK (review_score BETWEEN 1 AND 5),
    review_comment_title TEXT,
    review_comment_message TEXT,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    _batch_id TEXT NOT NULL,
    _updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (review_id, order_id)
);
CREATE INDEX IF NOT EXISTS idx_silver_reviews_order ON silver.reviews (order_id);
CREATE INDEX IF NOT EXISTS idx_silver_reviews_score ON silver.reviews (review_score);
