# Metabase Dashboard Setup & Metric Definitions

## Connecting Metabase OSS to `ecommerce_dw`

1. Start Docker Compose (`docker compose up -d --build`) and open `http://127.0.0.1:3000`.
2. Complete the one-time Metabase admin setup wizard.
3. Add a **PostgreSQL** database connection using the **least-privilege read-only user**:
   - **Host:** `postgres`
   - **Port:** `5432`
   - **Database name:** `ecommerce_dw`
   - **Username:** value of `POSTGRES_BI_USER` from `.env` (default `bi_reader`)
   - **Password:** value of `POSTGRES_BI_PASSWORD` from `.env`
   - **Schemas:** `gold` (read-only access enforced at PostgreSQL level)

## Dashboards & Metric Definitions

| Dashboard | SQL File | Metrics Defined |
| --- | --- | --- |
| **1. Executive Sales Overview** | `dashboard/queries/01_executive_sales_overview.sql` | `total_orders`, `delivered_orders`, `total_gmv` (sum of `items_revenue + freight_total`), `items_revenue`, `avg_order_value`, monthly revenue, daily orders |
| **2. Product Analytics** | `dashboard/queries/02_product_analytics.sql` | Top 10 products by `price` revenue, category order count, units sold, freight, total value |
| **3. Customer Analytics** | `dashboard/queries/03_customer_analytics.sql` | Unique customers by state (`customer_unique_id`), repeat vs one-time segment (`total_orders > 1`), top 10 cities |
| **4. Delivery Analytics** | `dashboard/queries/04_delivery_analytics.sql` | Average `delivery_time_days` (`delivered_customer_date - purchase_timestamp`), late delivery % (`delivered > estimated`), order status mix |
| **5. Payment Analytics** | `dashboard/queries/05_payment_analytics.sql` | Payment value & count by `payment_type`, average ticket, credit-card installment distribution |

> **Data Integrity Note:** When `DATA_SOURCE_MODE=sample`, all charts reflect **synthetic demonstration data**, not real Olist business performance. Always disclose dataset mode when presenting dashboards.
