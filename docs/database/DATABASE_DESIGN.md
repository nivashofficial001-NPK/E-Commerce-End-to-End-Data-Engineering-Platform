# Database Design & Star Schema Documentation

## Logical Databases (PostgreSQL 16)

| Database | Owner | Purpose |
| --- | --- | --- |
| `ecommerce_dw` | `etl_user` | Central data warehouse (`bronze`, `silver`, `gold`, `audit` schemas) |
| `airflow_metadata` | `airflow_user` | Apache Airflow DAG runs, task instances, and connections |
| `metabase_app` | `metabase_user` | Metabase internal state (questions, dashboards, users) |

## Least-Privilege Access

- `etl_user`: Read/write on `bronze`, `silver`, `gold`, `audit` inside `ecommerce_dw`.
- `bi_reader`: `SELECT`-only access on `gold` schema (used by Metabase so dashboards cannot modify warehouse data or read raw PII/rejected tables).
- `airflow_user`: Owner of `airflow_metadata` only.

## Warehouse Schemas Inside `ecommerce_dw`

### 1. Bronze (`bronze`) — Raw Immutable Landing Zone
Stores exact source columns as `TEXT` plus ingestion metadata:
- `_batch_id` — unique pipeline run identifier
- `_source_file` — source CSV filename
- `_ingested_at` — ingestion UTC timestamp
- `_row_hash` — deterministic SHA-256 hash of source payload (unique index enforces idempotent incremental loads)
- `_is_synthetic` — `TRUE`/`1` when loaded from synthetic demo data

Tables: `raw_customers`, `raw_orders`, `raw_order_items`, `raw_payments`, `raw_reviews`, `raw_products`, `raw_sellers`, `raw_geolocation`, `raw_category_translation`.

### 2. Silver (`silver`) — Cleaned & Conformed Layer
Strongly typed, deduplicated, trimmed, standardized tables with enforced referential integrity. Bad/invalid rows are quarantined in `audit.rejected_records` and exported to `data/rejected/`.

Tables: `category_translation`, `geolocation`, `customers`, `sellers`, `products`, `orders`, `order_items`, `payments`, `reviews`.

### 3. Gold (`gold`) — Star Schema Analytical Layer

```mermaid
erDiagram
    dim_customers ||--o{ fact_orders : "customer_id"
    dim_date ||--o{ fact_orders : "purchase_date_key"
    dim_customers ||--o{ fact_order_items : "customer_id"
    dim_products ||--o{ fact_order_items : "product_id"
    dim_sellers ||--o{ fact_order_items : "seller_id"
    dim_date ||--o{ fact_order_items : "purchase_date_key"
    fact_orders ||--o{ fact_order_items : "order_id"
    fact_orders ||--o{ fact_payments : "order_id"
    dim_customers ||--o{ fact_payments : "customer_id"
    dim_date ||--o{ fact_payments : "purchase_date_key"
    fact_orders ||--o{ fact_reviews : "order_id"
    dim_customers ||--o{ fact_reviews : "customer_id"
    dim_date ||--o{ fact_reviews : "review_date_key"
    dim_geolocation }o..o{ dim_customers : "zip_code_prefix"
    dim_geolocation }o..o{ dim_sellers : "zip_code_prefix"
```

#### Fact Table Grains (Preventing Double-Counting)

| Fact Table | Primary Key | Grain |
| --- | --- | --- |
| `gold.fact_orders` | `order_id` | Exactly **1 row per unique order** |
| `gold.fact_order_items` | `(order_id, order_item_id)` | Exactly **1 row per line item in an order** |
| `gold.fact_payments` | `(order_id, payment_sequential)` | Exactly **1 row per payment transaction/instrument on an order** |
| `gold.fact_reviews` | `(review_id, order_id)` | Exactly **1 row per customer review linked to an order** |

### 4. Audit (`audit`) — Observability & Governance
- `audit.pipeline_runs`: One row per batch execution (counts, status, duration, mode, synthetic flag).
- `audit.ingestion_watermarks`: SHA-256 file fingerprint & row count per dataset for incremental skipping.
- `audit.data_quality_results`: Automated PASS/FAIL/WARN quality check results per layer.
- `audit.rejected_records`: Quarantined invalid records with explicit stage, table, reason, and JSON payload.
