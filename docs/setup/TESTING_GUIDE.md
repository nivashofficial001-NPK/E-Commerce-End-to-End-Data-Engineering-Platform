# Testing Guide

## Test Categories

| Suite | File | What It Verifies |
| --- | --- | --- |
| **Unit** | `tests/unit/test_cleaners_and_validator.py` | String/ID/zip/state cleaning, numeric bounds, status/payment domains, delivery duration/late flags, CSV validation, raw vs synthetic isolation |
| **Integration** | `tests/integration/test_etl_pipeline.py` | Full end-to-end Bronze → Silver → Gold → Audit run on isolated temp warehouse, dirty row quarantine, SHA-256 incremental skip, idempotent zero-duplicate rerun, synthetic flag tracking |
| **Pipeline** | `tests/pipeline/test_pipeline_artifacts.py` | Airflow DAG Python AST validity & required tasks, dbt model inventory, absence of hardcoded secrets in `docker-compose.yml` and `profiles.yml.example`, dashboard SQL file presence |

## Running Tests

Without extra dependencies (Python stdlib):
```bash
python -m unittest discover -s tests -v
```

With pytest installed:
```bash
pytest tests/ -v
```

## Verifying Dashboard SQL Queries

```bash
python scripts/verify_dashboard_queries.py --backend sqlite
```

## Running dbt Tests (PostgreSQL 16)

```bash
cd dbt_project
dbt test --profiles-dir .
```
