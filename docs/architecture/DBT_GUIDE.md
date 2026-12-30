# dbt Guide (`ecommerce_dbt`)

## Project Layout

- `dbt_project/dbt_project.yml` — project config (`staging` as views in `silver`, `marts` as tables in `gold`).
- `dbt_project/profiles.yml.example` — template reading all PostgreSQL credentials from env vars.
- `dbt_project/macros/generate_schema_name.sql` — ensures exact `silver` and `gold` schema names (instead of `gold_silver`/`gold_gold`).
- `dbt_project/models/staging/` — 8 staging views (`stg_customers`, `stg_orders`, `stg_products`, `stg_order_items`, `stg_payments`, `stg_reviews`, `stg_sellers`, `stg_geolocation`) + `sources.yml` + `schema.yml`.
- `dbt_project/models/marts/dimensions/` — `dim_customers`, `dim_products`, `dim_sellers`, `dim_geolocation`, `dim_date`.
- `dbt_project/models/marts/facts/` — `fact_orders`, `fact_order_items`, `fact_payments`, `fact_reviews`.
- `dbt_project/tests/` — custom singular SQL tests (`assert_fact_orders_positive_revenue.sql`, `assert_no_orphan_order_items.sql`).

## Running dbt Manually (PostgreSQL 16)

1. Copy `dbt_project/profiles.yml.example` to `dbt_project/profiles.yml` (gitignored).
2. Ensure `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DW_DB`, `POSTGRES_DW_USER`, and `POSTGRES_DW_PASSWORD` are exported in your environment.
3. Run:
   ```bash
   cd dbt_project
   dbt debug --profiles-dir .
   dbt run --profiles-dir .
   dbt test --profiles-dir .
   ```

Inside the Airflow Docker container, dbt is pre-installed in an isolated virtualenv at `/opt/dbt_venv/bin/dbt`.

## Note About Offline Execution

When PostgreSQL 16 and `dbt-core` are not installed locally, `scripts/run_pipeline.py --backend sqlite` executes the equivalent Star Schema SQL transformations via `transformations/gold/gold_builder.py` so the local warehouse remains runnable and testable.
