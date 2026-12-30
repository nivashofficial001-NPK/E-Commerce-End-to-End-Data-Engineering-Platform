<div align="center">

  <img src="docs/screenshots/project_logo.svg" alt="E-Commerce Data Engineering Platform Logo" width="88" height="88" />

  <h1>E-Commerce End-to-End Data Engineering Platform</h1>

  <p>
    <strong>A production-inspired, laptop-friendly Medallion Architecture (Bronze → Silver → Gold) Data Engineering platform built around the Brazilian E-Commerce (Olist) data model.</strong>
  </p>

  <!-- Tech Stack / Programming Icons -->
  <p>
    <img src="https://img.shields.io/badge/Python-3.11+-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python" />
    <img src="https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL" />
    <img src="https://img.shields.io/badge/Apache%20Airflow-2.10.5-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white" alt="Apache Airflow" />
    <img src="https://img.shields.io/badge/dbt-Core%201.8-FF694B?style=for-the-badge&logo=dbt&logoColor=white" alt="dbt Core" />
    <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker" />
    <img src="https://img.shields.io/badge/Metabase-OSS-509EE3?style=for-the-badge&logo=metabase&logoColor=white" alt="Metabase" />
  </p>

  <p>
    <img src="https://img.shields.io/badge/SQLite-3-003B57?style=flat-square&logo=sqlite&logoColor=white" alt="SQLite" />
    <img src="https://img.shields.io/badge/Pandas-2.2.3-150458?style=flat-square&logo=pandas&logoColor=white" alt="Pandas" />
    <img src="https://img.shields.io/badge/SQLAlchemy-1.4.54-D71F00?style=flat-square&logo=sqlalchemy&logoColor=white" alt="SQLAlchemy" />
    <img src="https://img.shields.io/badge/Pytest-8.3.4-0A9EDC?style=flat-square&logo=pytest&logoColor=white" alt="Pytest" />
    <img src="https://img.shields.io/badge/Git-Ready-F05032?style=flat-square&logo=git&logoColor=white" alt="Git" />
    <img src="https://img.shields.io/badge/License-MIT-22C55E?style=flat-square" alt="MIT License" />
  </p>

  <br />

  <!-- Centered Live Dashboard Screenshots -->
  <h3>Executive Sales Dashboard</h3>
  <img src="docs/screenshots/dashboard_executive_sales.jpg" alt="Executive Sales Overview Dashboard" width="90%" />

  <br /><br />

  <h3>Delivery &amp; Reviews Analytics</h3>
  <img src="docs/screenshots/dashboard_delivery_reviews.jpg" alt="Delivery and Reviews Analytics Dashboard" width="90%" />

  <br /><br />

  <h3>User CSV Upload &amp; Validation Workspace</h3>
  <img src="docs/screenshots/dashboard_upload_csv.jpg" alt="User CSV Upload Workspace" width="90%" />

</div>

---

## 1. Project Introduction

This repository implements an end-to-end modern data engineering stack covering automated ingestion, schema validation, idempotent incremental loading, data cleaning, rejected-record quarantine, star-schema dimensional modeling, SQL analytics transformations, orchestration, automated testing, and BI dashboard queries.

## 2. Business Problem

E-commerce operations generate siloed operational datasets across customers, orders, order items, products, sellers, payments, reviews, and geolocation. Without a centralized, governed warehouse, analysts face duplicate counts, inconsistent schemas, broken foreign keys, slow ad-hoc CSV joins, and unreliable KPI reporting.

## 3. Project Objectives

1. Collect and validate multi-source e-commerce CSV datasets.
2. Preserve lossless raw snapshots with lineage metadata in the **Bronze** layer.
3. Clean, type, deduplicate, and enforce referential integrity in the **Silver** layer.
4. Quarantine invalid records with explicit rejection reasons (never silently drop data).
5. Build a **Gold** Star Schema data warehouse with documented fact grains.
6. Orchestrate daily and manual runs using **Apache Airflow 2.10.5 (`LocalExecutor`)**.
7. Implement analytical SQL transformations and tests using **dbt Core (`dbt-postgres`)**.
8. Power 5 business dashboards in **Metabase Open Source Edition**.
9. Run comfortably on a standard 16 GB Windows 11 laptop without GPUs, Kubernetes, or paid cloud services.

## 4. System Architecture

```mermaid
flowchart TB
    A["CSV Sources\n(data/raw/ OR data/sample/)"] --> B["File & Schema Validator\n(ingestion/validation/)"]
    B --> C["Chunked Python ETL\n(ingestion/extract/ & load/)"]
    C --> D["PostgreSQL 16 (ecommerce_dw)\nBronze Schema"]
    D --> E["Silver Schema\nCleaned + Deduped + FK Checked"]
    E --> F["dbt Core (dbt-postgres)\nStaging Views + Mart Tables"]
    F --> G["Gold Star Schema\n5 Dimensions + 4 Facts"]
    G --> H["Metabase OSS\n5 BI Dashboards (bi_reader)"]
    E --> I["Audit Schema\nRuns, Watermarks, DQ, Rejects"]
    J["Apache Airflow 2.10.5 (LocalExecutor)"] -. orchestrates .-> B
    J -. orchestrates .-> C
    J -. orchestrates .-> F
```

See [SYSTEM_ARCHITECTURE.md](docs/architecture/SYSTEM_ARCHITECTURE.md) for the full design.

## 5. Technology Stack

| Area | Technology |
| --- | --- |
| Programming | Python 3.11 (Docker), Pandas 2.2.3, SQLAlchemy 1.4.54, Pytest 8.3.4 |
| Warehouse DB | PostgreSQL 16 (`ecommerce_dw`, `airflow_metadata`, `metabase_app`) |
| Offline Dev DB | SQLite 3 (attached `bronze`, `silver`, `gold`, `audit` schemas via `DB_BACKEND=sqlite`) |
| Orchestration | Apache Airflow 2.10.5 (`LocalExecutor`) |
| Transformation | dbt Core 1.8.8 + `dbt-postgres` 1.8.2 (isolated `/opt/dbt_venv`) |
| Visualization | Metabase Open Source Edition (`v0.51.4`) |
| Containers | Docker & Docker Compose |

See [DEPENDENCY_COMPATIBILITY.md](docs/setup/DEPENDENCY_COMPATIBILITY.md) for exact version constraints.

## 6. Dataset Information

- **Official Source:** [Brazilian E-Commerce Public Dataset by Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
- **Expected 9 CSVs:** customers, orders, order_items, order_payments, order_reviews, products, sellers, geolocation, product_category_name_translation.
- **No Fake Downloads:** The Kaggle dataset is **not** bundled here. Follow [DATASET_DOWNLOAD_GUIDE.md](docs/setup/DATASET_DOWNLOAD_GUIDE.md) to download manually into `data/raw/`, OR run the deterministic synthetic generator into `data/sample/`:

```bash
python scripts/generate_sample_data.py
python scripts/validate_dataset.py --mode sample
```

Raw (`data/raw/`) and synthetic (`data/sample/`) datasets are **strictly isolated** and never mixed.

## 7. Installation Instructions

### Option A — Quick Offline Local Run (No Docker Needed)

```bash
python scripts/generate_sample_data.py
python scripts/validate_dataset.py --mode sample
python scripts/run_pipeline.py --backend sqlite --mode sample
python scripts/verify_dashboard_queries.py --backend sqlite
python -m unittest discover -s tests -v

# Launch the interactive local web dashboard (with CSV upload, SVG charts & live ETL trigger)
python scripts/local_dashboard.py --host 127.0.0.1 --port 8050 --backend sqlite
```

### Option B — Full Docker Stack (PostgreSQL 16 + Airflow + Metabase)

```bash
cp .env.example .env
# Edit .env and set strong local passwords (never commit .env!)
python scripts/generate_sample_data.py
docker compose up -d --build
```

## 8. Environment Configuration

Copy `.env.example` to `.env`. All database passwords, Airflow admin passwords, and Metabase settings come from environment variables. Real `.env` and `dbt_project/profiles.yml` files are ignored by `.gitignore`.

## 9. Database Architecture

Two core logical databases (`ecommerce_dw`, `airflow_metadata`) plus `metabase_app` run on one lightweight PostgreSQL 16 server. `ecommerce_dw` contains four schemas: `bronze`, `silver`, `gold`, and `audit`. See [DATABASE_DESIGN.md](docs/database/DATABASE_DESIGN.md).

## 10. ETL Explanation

- **Streaming CSV Extractor:** `ingestion/extract/csv_extractor.py` reads in bounded chunks (`ETL_BATCH_SIZE=5000`).
- **Incremental + Idempotent Loader:** `ingestion/load/bronze_loader.py` computes SHA-256 file watermarks (`audit.ingestion_watermarks`) to skip unchanged files, plus per-row `_row_hash` unique constraints (`ON CONFLICT DO NOTHING`) to prevent duplicate Bronze rows.
- **Silver Transformer:** `transformations/silver/silver_transformer.py` cleans strings/zips/states/dates, handles missing product categories (`unknown`), deduplicates keys, enforces FKs, and quarantines bad rows into `audit.rejected_records` and `data/rejected/`.
- See [ETL_DOCUMENTATION.md](docs/architecture/ETL_DOCUMENTATION.md).

## 11. Bronze / Silver / Gold Layers

- **Bronze:** Raw text columns + `_batch_id`, `_source_file`, `_ingested_at`, `_row_hash`, `_is_synthetic`.
- **Silver:** Cleaned, typed, deduplicated operational tables + delivery duration and late flags.
- **Gold:** Star schema (`dim_customers`, `dim_products`, `dim_sellers`, `dim_geolocation`, `dim_date`, `fact_orders`, `fact_order_items`, `fact_payments`, `fact_reviews`).

## 12. Airflow DAG Explanation

DAG `ecommerce_data_pipeline` (`airflow/dags/ecommerce_data_pipeline.py`):
`check_source_files` → `validate_source_files` → `extract_data` → `load_bronze` → `transform_silver` → `run_dbt_models` → `validate_gold` → `generate_pipeline_report`.
See [AIRFLOW_GUIDE.md](docs/architecture/AIRFLOW_GUIDE.md).

## 13. dbt Model Explanation

`dbt_project/` (`ecommerce_dbt`) contains 8 staging views (`silver`), 5 dimension tables (`gold`), 4 fact tables (`gold`), `generate_schema_name` macro, `sources.yml`, `schema.yml` tests (`not_null`, `unique`, `relationships`, `accepted_values`), and 2 custom singular SQL tests.
See [DBT_GUIDE.md](docs/architecture/DBT_GUIDE.md).

## 14. Data Quality Framework

`ingestion/validation/data_quality.py` executes 14 automated checks across Silver and Gold tables and stores every result in `audit.data_quality_results`. Invalid rows are quarantined in `audit.rejected_records` and exported to `data/rejected/<batch_id>_rejected.jsonl`.

## 15. Dashboard Explanation

Five ready-to-use Metabase dashboards backed by verified SQL queries in `dashboard/queries/`:
1. Executive Sales Overview (`01_executive_sales_overview.sql`)
2. Product Analytics (`02_product_analytics.sql`)
3. Customer Analytics (`03_customer_analytics.sql`)
4. Delivery Analytics (`04_delivery_analytics.sql`)
5. Payment Analytics (`05_payment_analytics.sql`)

See [DASHBOARD_GUIDE.md](dashboard/documentation/DASHBOARD_GUIDE.md).

## 16. Testing Instructions

```bash
# Built-in unittest runner (zero extra deps)
python -m unittest discover -s tests -v

# Or pytest (inside Docker / Python 3.11 venv)
pytest tests/ -v
```

See [TESTING_GUIDE.md](docs/setup/TESTING_GUIDE.md).

## 17. Docker Commands

```bash
docker compose up -d --build   # Build and start all services
docker compose ps              # Check service health
docker compose logs -f         # Tail logs
docker compose down            # Stop containers (volumes preserved)
```

See [DEPLOYMENT_GUIDE.md](docs/setup/DEPLOYMENT_GUIDE.md).

## 18. Troubleshooting

See [TROUBLESHOOTING.md](docs/setup/TROUBLESHOOTING.md).

## 19. Screenshots

<div align="center">

| Dashboard View | Screenshot |
| --- | --- |
| **Executive Sales Overview** | <img src="docs/screenshots/dashboard_executive_sales.jpg" alt="Executive Sales Dashboard" width="380" /> |
| **Delivery &amp; Reviews Analytics** | <img src="docs/screenshots/dashboard_delivery_reviews.jpg" alt="Delivery & Reviews Dashboard" width="380" /> |
| **User CSV Upload Workspace** | <img src="docs/screenshots/dashboard_upload_csv.jpg" alt="User CSV Upload Workspace" width="380" /> |

</div>

Additional screenshots you can add after starting Docker services:
- Airflow DAG graph view (`docs/screenshots/airflow_dag.png`)
- Metabase Executive Sales Overview (`docs/screenshots/metabase_executive.png`)

## 20. Future Improvements

- Add Great Expectations / Soda Core contract checks for column distributions.
- Add SCD Type 2 history tracking for `dim_customers` and `dim_products` via `dbt snapshot`.
- Add GitHub Actions CI pipeline running `pytest`, SQL linting (`sqlfluff`), and `dbt parse`.
- Add Prometheus/Grafana alerts or Slack/email SLA callbacks on Airflow DAG failures.
- Add incremental `MERGE` strategies on dbt fact models for multi-million-row real workloads.

---

## Learning Guide (Tamil + English)

Read [PROJECT_LEARNING_GUIDE.md](docs/setup/PROJECT_LEARNING_GUIDE.md) for a simple bilingual explanation of every concept in this project.

## License

Licensed under the [MIT License](LICENSE).
