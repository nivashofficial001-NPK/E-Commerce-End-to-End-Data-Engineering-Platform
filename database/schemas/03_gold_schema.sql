-- ============================================================================
-- GOLD SCHEMA (PostgreSQL 16) — Star Schema Analytical Data Warehouse
-- NOTE: In Docker with dbt, dbt models manage/refresh these tables.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- Dimensions
CREATE TABLE IF NOT EXISTS gold.dim_geolocation (
    zip_code_prefix VARCHAR(10) PRIMARY KEY,
    city VARCHAR(120) NOT NULL,
    state CHAR(2) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    sample_count INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key INTEGER PRIMARY KEY,          -- YYYYMMDD
    full_date DATE NOT NULL UNIQUE,
    year INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    month INTEGER NOT NULL,
    month_name VARCHAR(20) NOT NULL,
    year_month CHAR(7) NOT NULL,           -- YYYY-MM
    day INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,          -- 1=Mon .. 7=Sun
    day_name VARCHAR(20) NOT NULL,
    is_weekend BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    customer_unique_id VARCHAR(64) NOT NULL,
    zip_code_prefix VARCHAR(10) NOT NULL,
    city VARCHAR(120) NOT NULL,
    state CHAR(2) NOT NULL,
    total_orders INTEGER NOT NULL DEFAULT 0,
    is_repeat_customer BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS idx_gold_dim_cust_unique ON gold.dim_customers (customer_unique_id);
CREATE INDEX IF NOT EXISTS idx_gold_dim_cust_state ON gold.dim_customers (state);

CREATE TABLE IF NOT EXISTS gold.dim_products (
    product_id VARCHAR(64) PRIMARY KEY,
    category_name_pt VARCHAR(120) NOT NULL,
    category_name_en VARCHAR(120) NOT NULL,
    product_weight_g NUMERIC(12, 2),
    product_length_cm NUMERIC(12, 2),
    product_height_cm NUMERIC(12, 2),
    product_width_cm NUMERIC(12, 2),
    product_volume_cm3 NUMERIC(16, 2),
    product_photos_qty INTEGER
);
CREATE INDEX IF NOT EXISTS idx_gold_dim_prod_cat ON gold.dim_products (category_name_en);

CREATE TABLE IF NOT EXISTS gold.dim_sellers (
    seller_id VARCHAR(64) PRIMARY KEY,
    zip_code_prefix VARCHAR(10) NOT NULL,
    city VARCHAR(120) NOT NULL,
    state CHAR(2) NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_gold_dim_seller_state ON gold.dim_sellers (state);

-- Facts
-- Grain: 1 row per unique order_id
CREATE TABLE IF NOT EXISTS gold.fact_orders (
    order_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64) NOT NULL REFERENCES gold.dim_customers (customer_id),
    purchase_date_key INTEGER NOT NULL REFERENCES gold.dim_date (date_key),
    order_status VARCHAR(32) NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    item_count INTEGER NOT NULL DEFAULT 0,
    items_revenue NUMERIC(14, 2) NOT NULL DEFAULT 0,
    freight_total NUMERIC(14, 2) NOT NULL DEFAULT 0,
    order_total_value NUMERIC(14, 2) NOT NULL DEFAULT 0,
    payment_total NUMERIC(14, 2) NOT NULL DEFAULT 0,
    delivery_time_days NUMERIC(10, 2),
    is_delivered BOOLEAN NOT NULL DEFAULT FALSE,
    is_late_delivery BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS idx_gold_fact_orders_date ON gold.fact_orders (purchase_date_key);
CREATE INDEX IF NOT EXISTS idx_gold_fact_orders_cust ON gold.fact_orders (customer_id);
CREATE INDEX IF NOT EXISTS idx_gold_fact_orders_status ON gold.fact_orders (order_status);

-- Grain: 1 row per (order_id, order_item_id)
CREATE TABLE IF NOT EXISTS gold.fact_order_items (
    order_id VARCHAR(64) NOT NULL REFERENCES gold.fact_orders (order_id),
    order_item_id INTEGER NOT NULL,
    product_id VARCHAR(64) NOT NULL REFERENCES gold.dim_products (product_id),
    seller_id VARCHAR(64) NOT NULL REFERENCES gold.dim_sellers (seller_id),
    customer_id VARCHAR(64) NOT NULL REFERENCES gold.dim_customers (customer_id),
    purchase_date_key INTEGER NOT NULL REFERENCES gold.dim_date (date_key),
    price NUMERIC(12, 2) NOT NULL,
    freight_value NUMERIC(12, 2) NOT NULL,
    total_item_value NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);
CREATE INDEX IF NOT EXISTS idx_gold_fact_oi_prod ON gold.fact_order_items (product_id);
CREATE INDEX IF NOT EXISTS idx_gold_fact_oi_seller ON gold.fact_order_items (seller_id);
CREATE INDEX IF NOT EXISTS idx_gold_fact_oi_date ON gold.fact_order_items (purchase_date_key);

-- Grain: 1 row per (order_id, payment_sequential)
CREATE TABLE IF NOT EXISTS gold.fact_payments (
    order_id VARCHAR(64) NOT NULL REFERENCES gold.fact_orders (order_id),
    payment_sequential INTEGER NOT NULL,
    customer_id VARCHAR(64) NOT NULL REFERENCES gold.dim_customers (customer_id),
    purchase_date_key INTEGER NOT NULL REFERENCES gold.dim_date (date_key),
    payment_type VARCHAR(32) NOT NULL,
    payment_installments INTEGER NOT NULL,
    payment_value NUMERIC(12, 2) NOT NULL,
    PRIMARY KEY (order_id, payment_sequential)
);
CREATE INDEX IF NOT EXISTS idx_gold_fact_pay_type ON gold.fact_payments (payment_type);
CREATE INDEX IF NOT EXISTS idx_gold_fact_pay_date ON gold.fact_payments (purchase_date_key);

-- Grain: 1 row per (review_id, order_id)
CREATE TABLE IF NOT EXISTS gold.fact_reviews (
    review_id VARCHAR(64) NOT NULL,
    order_id VARCHAR(64) NOT NULL REFERENCES gold.fact_orders (order_id),
    customer_id VARCHAR(64) NOT NULL REFERENCES gold.dim_customers (customer_id),
    review_date_key INTEGER REFERENCES gold.dim_date (date_key),
    review_score INTEGER NOT NULL,
    has_comment BOOLEAN NOT NULL DEFAULT FALSE,
    review_creation_date TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    PRIMARY KEY (review_id, order_id)
);
CREATE INDEX IF NOT EXISTS idx_gold_fact_rev_order ON gold.fact_reviews (order_id);
CREATE INDEX IF NOT EXISTS idx_gold_fact_rev_score ON gold.fact_reviews (review_score);
