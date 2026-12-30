# Troubleshooting Guide

## Common Issues & Fixes

1. **`docker` command not found on Windows**
   - Install Docker Desktop for Windows with WSL2 backend, restart terminal, and confirm `docker --version` works.
   - Until Docker is installed, run the platform locally using `python scripts/run_pipeline.py --backend sqlite --mode sample`.

2. **Airflow fails to install on native Windows / Python 3.13**
   - Apache Airflow 2.10.5 supports Linux + Python 3.8–3.12. Always run Airflow inside the provided Docker Compose setup (Python 3.11 on Linux).

3. **`CRITICAL: Synthetic manifest detected inside raw data directory`**
   - You accidentally copied demo files into `data/raw/` while `DATA_SOURCE_MODE=raw`. Delete sample files from `data/raw/` or switch `DATA_SOURCE_MODE=sample`.

4. **`POSTGRES_DW_PASSWORD environment variable is required`**
   - Copy `.env.example` to `.env` and populate passwords before running with `DB_BACKEND=postgres`.

5. **Out-of-memory or slow Docker startup on 16 GB laptop**
   - Memory limits are pre-configured in `docker-compose.yml` (~4.8 GB peak across all containers). Close unused browser tabs/IDEs or run `docker compose up -d postgres airflow-webserver airflow-scheduler` first before starting Metabase.

6. **dbt creates `gold_gold` schema instead of `gold`**
   - Verify `dbt_project/macros/generate_schema_name.sql` is present. It overrides dbt's default concatenation behavior.
