# Apache Airflow Orchestration Guide

## DAG Overview

- **DAG ID:** `ecommerce_data_pipeline`
- **File:** `airflow/dags/ecommerce_data_pipeline.py`
- **Executor:** `LocalExecutor` (no Celery/Redis)
- **Metadata DB:** `airflow_metadata` on PostgreSQL 16
- **Schedule:** `@daily` (`catchup=False`, `max_active_runs=1`, paused on creation)

## Task Dependency Chain

```text
check_source_files
  -> validate_source_files
  -> extract_data
  -> load_bronze
  -> transform_silver
  -> run_dbt_models
  -> validate_gold
  -> generate_pipeline_report
```

## Reliability Settings

- `retries`: `2`
- `retry_delay`: `2 minutes`
- `execution_timeout`: `30 minutes` (`20 minutes` for `run_dbt_models`)
- `depends_on_past`: `False` (allows manual backfill/rerun)
- All tasks are idempotent: rerunning a DAG run will not duplicate Bronze, Silver, or Gold business records.

## Triggering Manually

1. Open http://127.0.0.1:8080 (credentials from your `.env`).
2. Unpause `ecommerce_data_pipeline`.
3. Click **Trigger DAG** (Play icon).
4. Or trigger from CLI:
   ```bash
   docker compose exec airflow-scheduler airflow dags trigger ecommerce_data_pipeline
   ```
