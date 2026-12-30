"""Apache Airflow DAG: ecommerce_data_pipeline.

Orchestrates the end-to-end E-Commerce Data Engineering Platform:
  1. check_source_files
  2. validate_source_files
  3. extract_data
  4. load_bronze
  5. transform_silver
  6. run_dbt_models
  7. validate_gold
  8. generate_pipeline_report

Designed for Airflow 2.10.5 with LocalExecutor and PostgreSQL metadata DB.
Does NOT trigger automatically on initialization (`catchup=False`, paused at creation).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict

# Ensure project root is importable inside Airflow containers and local tests
PROJECT_ROOT = Path(os.getenv("PROJECT_ROOT", "/opt/airflow/project"))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG
from airflow.operators.python import PythonOperator

DAG_ID = "ecommerce_data_pipeline"

DEFAULT_ARGS: Dict[str, Any] = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
}


def _make_batch_id(context: Dict[str, Any]) -> str:
    run_id = str(context.get("run_id", "manual")).replace(":", "_").replace("+", "_").replace(" ", "_")
    return f"af_{run_id}"[:64]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def task_check_source_files(**context: Any) -> Dict[str, Any]:
    from config.settings import get_expected_datasets, get_settings

    cfg = get_settings()
    source_dir = cfg.active_source_dir
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Source directory does not exist: {source_dir}")

    expected = get_expected_datasets()
    missing = [str(spec["filename"]) for spec in expected.values() if not (source_dir / str(spec["filename"])).is_file()]
    if missing:
        raise FileNotFoundError(f"Missing expected CSV files in {source_dir}: {missing}")

    result = {
        "source_dir": str(source_dir),
        "data_source_mode": cfg.data_source_mode,
        "file_count": len(expected),
    }
    print(f"[check_source_files] OK: {json.dumps(result)}")
    return result


def task_validate_source_files(**context: Any) -> Dict[str, Any]:
    from config.settings import get_settings
    from ingestion.exceptions import DataValidationError
    from ingestion.validation.file_validator import validate_source_directory

    cfg = get_settings()
    report = validate_source_directory(cfg.active_source_dir, cfg.data_source_mode)
    if not report.all_valid:
        raise DataValidationError(f"Source validation failed: {json.dumps(report.to_dict())}")
    summary = {
        "all_valid": report.all_valid,
        "is_synthetic": report.is_synthetic,
        "total_rows": sum(r.row_count for r in report.file_results),
    }
    print(f"[validate_source_files] OK: {json.dumps(summary)}")
    return summary


def task_extract_data(**context: Any) -> Dict[str, Any]:
    """Verify CSV streaming readability and record file SHA-256 checksums."""
    from config.settings import get_expected_datasets, get_settings
    from ingestion.extract.csv_extractor import compute_file_sha256

    cfg = get_settings()
    checksums: Dict[str, str] = {}
    for name, spec in get_expected_datasets().items():
        fp = cfg.active_source_dir / str(spec["filename"])
        checksums[name] = compute_file_sha256(fp)
    print(f"[extract_data] Computed SHA-256 fingerprints for {len(checksums)} files.")
    return {"checksums": checksums}


def task_load_bronze(**context: Any) -> Dict[str, Any]:
    from config.settings import get_settings
    from ingestion.load.bronze_loader import load_bronze_layer
    from ingestion.load.db import DatabaseAdapter

    cfg = get_settings()
    batch_id = _make_batch_id(context)
    with DatabaseAdapter(cfg) as db:
        db.initialize_schemas()
        is_synth = (1 if cfg.is_synthetic_mode else 0) if db.backend == "sqlite" else cfg.is_synthetic_mode
        with db.transaction():
            if db.backend == "postgres":
                db.execute(
                    "INSERT INTO audit.pipeline_runs (batch_id, started_at, status, data_source_mode, is_synthetic) "
                    "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (batch_id) DO UPDATE SET status = 'RUNNING'",
                    (batch_id, _utc_now_iso(), "RUNNING", cfg.data_source_mode, is_synth),
                )
            else:
                db.execute(
                    "INSERT OR REPLACE INTO audit.pipeline_runs (batch_id, started_at, status, data_source_mode, is_synthetic) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    (batch_id, _utc_now_iso(), "RUNNING", cfg.data_source_mode, is_synth),
                )
        stats = load_bronze_layer(db, cfg, batch_id)
    result = {
        "batch_id": batch_id,
        "records_read": stats.records_read,
        "records_inserted": stats.records_inserted,
        "records_skipped_existing": stats.records_skipped_existing,
        "files_skipped_unchanged": stats.files_skipped_unchanged,
    }
    print(f"[load_bronze] OK: {json.dumps(result)}")
    return result


def task_transform_silver(**context: Any) -> Dict[str, Any]:
    from config.settings import get_settings
    from ingestion.load.db import DatabaseAdapter
    from transformations.silver.silver_transformer import transform_bronze_to_silver

    cfg = get_settings()
    batch_id = _make_batch_id(context)
    with DatabaseAdapter(cfg) as db:
        stats = transform_bronze_to_silver(db, cfg, batch_id)
    result = {
        "batch_id": batch_id,
        "records_loaded": stats.records_loaded,
        "records_rejected": stats.records_rejected,
        "rejected_file": stats.rejected_file,
    }
    print(f"[transform_silver] OK: {json.dumps(result)}")
    return result


def task_run_dbt_models(**context: Any) -> Dict[str, Any]:
    """Run `dbt run` and `dbt test` using isolated /opt/dbt_venv when available."""
    dbt_bin = os.getenv("DBT_BIN", "/opt/dbt_venv/bin/dbt")
    dbt_dir = Path(os.getenv("DBT_PROFILES_DIR", str(PROJECT_ROOT / "dbt_project")))

    if not Path(dbt_bin).is_file():
        dbt_bin = "dbt"

    env = dict(os.environ)
    env["DBT_PROFILES_DIR"] = str(dbt_dir)

    for subcmd in ("run", "test"):
        cmd = [dbt_bin, subcmd, "--project-dir", str(dbt_dir), "--profiles-dir", str(dbt_dir)]
        print(f"[run_dbt_models] Executing: {' '.join(cmd)}")
        proc = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=600)
        print(proc.stdout)
        if proc.returncode != 0:
            print(proc.stderr)
            raise RuntimeError(f"dbt {subcmd} failed with exit code {proc.returncode}")

    return {"dbt_status": "SUCCESS"}


def task_validate_gold(**context: Any) -> Dict[str, Any]:
    from config.settings import get_settings
    from ingestion.exceptions import DataQualityError
    from ingestion.load.db import DatabaseAdapter
    from ingestion.validation.data_quality import run_data_quality_checks

    cfg = get_settings()
    batch_id = _make_batch_id(context)
    with DatabaseAdapter(cfg) as db:
        results = run_data_quality_checks(db, batch_id)
    failed = [r for r in results if r.status == "FAIL"]
    summary = {"total_checks": len(results), "passed": len(results) - len(failed), "failed": len(failed)}
    print(f"[validate_gold] {json.dumps(summary)}")
    if failed:
        raise DataQualityError(f"Gold DQ checks failed: {[f.check_name for f in failed]}")
    return summary


def task_generate_pipeline_report(**context: Any) -> Dict[str, Any]:
    from config.settings import get_settings
    from ingestion.load.db import DatabaseAdapter

    cfg = get_settings()
    ti = context["ti"]
    batch_id = _make_batch_id(context)
    bronze = ti.xcom_pull(task_ids="load_bronze") or {}
    silver = ti.xcom_pull(task_ids="transform_silver") or {}
    dq = ti.xcom_pull(task_ids="validate_gold") or {}

    with DatabaseAdapter(cfg) as db:
        with db.transaction():
            db.execute(
                "UPDATE audit.pipeline_runs SET finished_at = %s, status = %s, "
                "records_read = %s, records_loaded_bronze = %s, records_skipped_existing = %s, "
                "records_loaded_silver = %s, records_rejected = %s WHERE batch_id = %s",
                (
                    _utc_now_iso(),
                    "SUCCESS",
                    int(bronze.get("records_read", 0)),
                    int(bronze.get("records_inserted", 0)),
                    int(bronze.get("records_skipped_existing", 0)),
                    int(silver.get("records_loaded", 0)),
                    int(silver.get("records_rejected", 0)),
                    batch_id,
                ),
            )

    report = {
        "batch_id": batch_id,
        "status": "SUCCESS",
        "generated_at": _utc_now_iso(),
        "data_source_mode": cfg.data_source_mode,
        "bronze": bronze,
        "silver": silver,
        "data_quality": dq,
    }
    cfg.reports_dir.mkdir(parents=True, exist_ok=True)
    out = cfg.reports_dir / f"{batch_id}_airflow_report.json"
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"[generate_pipeline_report] Saved {out}")
    return report


with DAG(
    dag_id=DAG_ID,
    description="End-to-end E-Commerce Medallion ETL & dbt Star Schema pipeline",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["ecommerce", "etl", "dbt", "medallion"],
) as dag:
    check_source_files = PythonOperator(
        task_id="check_source_files",
        python_callable=task_check_source_files,
    )
    validate_source_files = PythonOperator(
        task_id="validate_source_files",
        python_callable=task_validate_source_files,
    )
    extract_data = PythonOperator(
        task_id="extract_data",
        python_callable=task_extract_data,
    )
    load_bronze = PythonOperator(
        task_id="load_bronze",
        python_callable=task_load_bronze,
    )
    transform_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=task_transform_silver,
    )
    run_dbt_models = PythonOperator(
        task_id="run_dbt_models",
        python_callable=task_run_dbt_models,
        execution_timeout=timedelta(minutes=20),
    )
    validate_gold = PythonOperator(
        task_id="validate_gold",
        python_callable=task_validate_gold,
    )
    generate_pipeline_report = PythonOperator(
        task_id="generate_pipeline_report",
        python_callable=task_generate_pipeline_report,
    )

    (
        check_source_files
        >> validate_source_files
        >> extract_data
        >> load_bronze
        >> transform_silver
        >> run_dbt_models
        >> validate_gold
        >> generate_pipeline_report
    )
