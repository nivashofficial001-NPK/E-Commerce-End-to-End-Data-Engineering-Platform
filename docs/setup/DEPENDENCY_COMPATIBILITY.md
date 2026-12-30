# Dependency Compatibility Matrix

This document records the exact, pinned software versions for the E-Commerce End-to-End Data Engineering Platform and explains key compatibility decisions.

## Core Runtime Stack (Docker / Production-Style)

| Component | Version | Notes |
| --- | --- | --- |
| Python | `3.11.x` | Officially supported by Apache Airflow 2.10.5 and dbt-core 1.8.x |
| PostgreSQL | `16-alpine` | Shared lightweight server hosting `ecommerce_dw`, `airflow_metadata`, and `metabase_app` |
| Apache Airflow | `2.10.5` | Configured with `LocalExecutor` (no Celery/Redis overhead) |
| dbt Core | `1.8.8` | Installed in isolated `/opt/dbt_venv` inside Docker to avoid Airflow dependency clashes |
| dbt-postgres | `1.8.2` | Matched minor version with `dbt-core 1.8.x` |
| Metabase | `v0.51.x` (OSS) | Open Source Edition, pinned tag in `docker-compose.yml` |

## Python ETL Dependencies (`requirements.txt`)

| Package | Version | Why Pinned |
| --- | --- | --- |
| `pandas` | `2.2.3` | Compatible with Python 3.11 and Airflow 2.10.5 |
| `SQLAlchemy` | `1.4.54` | Airflow 2.10.5 requires `SQLAlchemy>=1.4.36,<2.0` |
| `psycopg2-binary` | `2.9.10` | PostgreSQL 16 driver |
| `PyYAML` | `6.0.2` | Configuration parsing |
| `python-dotenv` | `1.0.1` | Environment variable loading |
| `pytest` | `8.3.4` | Automated testing framework |
| `pytest-cov` | `6.0.0` | Test coverage reporting |
| `Faker` | `33.1.0` | Optional helper for synthetic data generation |
| `tabulate` | `0.9.0` | Console/report table formatting |

## Known Compatibility Notes

1. **Why dbt is isolated in `/opt/dbt_venv`:** Apache Airflow 2.10.5 constrains `protobuf`, `click`, `packaging`, and `jinja2` versions that can conflict with `dbt-core`. Running dbt inside `/opt/dbt_venv/bin/dbt` via Airflow's `BashOperator` guarantees zero dependency conflicts and predictable upgrades.
2. **Offline / No-Docker Development Mode:** When Docker or PostgreSQL 16 is not installed on a laptop (for example, bare Windows with Python 3.13), the ETL engine supports `DB_BACKEND=sqlite` using Python's built-in `sqlite3` (3.50.x) with attached databases (`bronze`, `silver`, `gold`, `audit`) and streaming `csv.DictReader` ingestion.
3. **Python 3.13 Compatibility:** Apache Airflow 2.10.5 does **not** support Python 3.13 or native Windows execution directly. Always run Airflow inside Docker (Linux + Python 3.11) or WSL2.
4. **Never Silently Upgrade Major Versions:** Upgrading `SQLAlchemy` to `2.x` breaks Airflow 2.10.5; upgrading `dbt-core` to `1.9+` requires updating `dbt-postgres` in lockstep and re-running `dbt test`.
