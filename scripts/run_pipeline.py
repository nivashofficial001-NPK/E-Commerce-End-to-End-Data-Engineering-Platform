"""End-to-end ETL Pipeline Runner (Validate -> Bronze -> Silver -> Gold -> DQ -> Report)."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from config.settings import Settings, get_settings
from ingestion.exceptions import DataQualityError, DataValidationError
from ingestion.load.bronze_loader import load_bronze_layer
from ingestion.load.db import DatabaseAdapter
from ingestion.logger import get_logger
from ingestion.validation.data_quality import run_data_quality_checks
from ingestion.validation.file_validator import validate_source_directory
from transformations.gold.gold_builder import build_gold_star_schema
from transformations.silver.silver_transformer import transform_bronze_to_silver


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def run_pipeline(
    settings: Settings | None = None,
    incremental: bool | None = None,
    build_gold: bool = True,
) -> Dict[str, Any]:
    """Execute full Bronze -> Silver -> Gold -> Audit ETL run and return summary dict."""
    cfg = settings or get_settings()
    logger = get_logger("etl.runner", log_dir=cfg.log_dir, level=cfg.log_level)
    batch_id = f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    started_at = _utc_now_iso()

    logger.info("Starting pipeline run %s | settings=%s", batch_id, cfg.safe_summary())

    validation_report = validate_source_directory(cfg.active_source_dir, cfg.data_source_mode)
    if not validation_report.all_valid:
        raise DataValidationError(
            f"Source validation failed for mode={cfg.data_source_mode} dir={cfg.active_source_dir}: "
            f"{json.dumps(validation_report.to_dict())}"
        )

    is_synth_val = None
    with DatabaseAdapter(cfg) as db:
        db.initialize_schemas()
        is_synth_val = (1 if cfg.is_synthetic_mode else 0) if db.backend == "sqlite" else cfg.is_synthetic_mode

        with db.transaction():
            db.execute(
                "INSERT INTO audit.pipeline_runs (batch_id, started_at, status, data_source_mode, is_synthetic) "
                "VALUES (%s, %s, %s, %s, %s)",
                (batch_id, started_at, "RUNNING", cfg.data_source_mode, is_synth_val),
            )

        try:
            bronze_stats = load_bronze_layer(db, cfg, batch_id, incremental=incremental)
            silver_stats = transform_bronze_to_silver(db, cfg, batch_id)
            gold_counts: Dict[str, int] = {}
            if build_gold:
                gold_counts = build_gold_star_schema(db, cfg)
            dq_results = run_data_quality_checks(db, batch_id)
            dq_failed = [r for r in dq_results if r.status == "FAIL"]

            finished_at = _utc_now_iso()
            final_status = "SUCCESS" if not dq_failed else "FAILED"
            err_msg = f"{len(dq_failed)} data quality check(s) failed." if dq_failed else None

            with db.transaction():
                db.execute(
                    "UPDATE audit.pipeline_runs SET finished_at = %s, status = %s, "
                    "records_read = %s, records_loaded_bronze = %s, records_skipped_existing = %s, "
                    "records_loaded_silver = %s, records_rejected = %s, error_message = %s "
                    "WHERE batch_id = %s",
                    (
                        finished_at,
                        final_status,
                        bronze_stats.records_read,
                        bronze_stats.records_inserted,
                        bronze_stats.records_skipped_existing,
                        silver_stats.records_loaded,
                        silver_stats.records_rejected,
                        err_msg,
                        batch_id,
                    ),
                )

            summary: Dict[str, Any] = {
                "batch_id": batch_id,
                "status": final_status,
                "started_at": started_at,
                "finished_at": finished_at,
                "settings": cfg.safe_summary(),
                "bronze": {
                    "records_read": bronze_stats.records_read,
                    "records_inserted": bronze_stats.records_inserted,
                    "records_skipped_existing": bronze_stats.records_skipped_existing,
                    "files_skipped_unchanged": bronze_stats.files_skipped_unchanged,
                    "per_table": bronze_stats.per_table,
                },
                "silver": {
                    "records_loaded": silver_stats.records_loaded,
                    "records_rejected": silver_stats.records_rejected,
                    "rejected_file": silver_stats.rejected_file,
                    "per_table": silver_stats.per_table,
                },
                "gold_counts": gold_counts,
                "data_quality": {
                    "total_checks": len(dq_results),
                    "passed": sum(1 for r in dq_results if r.status == "PASS"),
                    "failed": len(dq_failed),
                    "checks": [r.__dict__ for r in dq_results],
                },
            }

            cfg.reports_dir.mkdir(parents=True, exist_ok=True)
            report_json = cfg.reports_dir / f"{batch_id}_report.json"
            report_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")
            (cfg.reports_dir / "latest_report.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
            _write_markdown_report(cfg.reports_dir / "latest_report.md", summary)

            if dq_failed:
                raise DataQualityError(err_msg or "Data quality checks failed.")

            logger.info("Pipeline run %s finished with status=SUCCESS | report=%s", batch_id, report_json)
            return summary

        except Exception as exc:
            finished_at = _utc_now_iso()
            with db.transaction():
                db.execute(
                    "UPDATE audit.pipeline_runs SET finished_at = %s, status = %s, error_message = %s "
                    "WHERE batch_id = %s",
                    (finished_at, "FAILED", str(exc)[:1000], batch_id),
                )
            logger.error("Pipeline run %s FAILED: %s", batch_id, exc)
            raise


def _write_markdown_report(path: Path, summary: Dict[str, Any]) -> None:
    lines = [
        f"# Pipeline Execution Report — `{summary['batch_id']}`",
        "",
        f"- **Status:** `{summary['status']}`",
        f"- **Backend:** `{summary['settings']['db_backend']}`",
        f"- **Data Source Mode:** `{summary['settings']['data_source_mode']}` (Synthetic: `{summary['settings']['is_synthetic_data']}`)",
        f"- **Started At:** `{summary['started_at']}`",
        f"- **Finished At:** `{summary['finished_at']}`",
        "",
        "## Bronze Layer",
        f"- Records Read: `{summary['bronze']['records_read']}`",
        f"- Records Inserted: `{summary['bronze']['records_inserted']}`",
        f"- Duplicate/Existing Skipped: `{summary['bronze']['records_skipped_existing']}`",
        f"- Unchanged Files Skipped (Incremental): `{len(summary['bronze']['files_skipped_unchanged'])}`",
        "",
        "## Silver Layer",
        f"- Records Loaded: `{summary['silver']['records_loaded']}`",
        f"- Records Rejected (Quarantined): `{summary['silver']['records_rejected']}`",
        f"- Rejected File: `{summary['silver']['rejected_file']}`",
        "",
        "## Gold Layer Row Counts",
        "| Table | Rows |",
        "| --- | ---: |",
    ]
    for tbl, cnt in summary["gold_counts"].items():
        lines.append(f"| `{tbl}` | {cnt} |")
    lines.extend([
        "",
        "## Data Quality Checks",
        f"- Total: `{summary['data_quality']['total_checks']}` | Passed: `{summary['data_quality']['passed']}` | Failed: `{summary['data_quality']['failed']}`",
        "",
        "| Layer | Table | Check | Status | Failed |",
        "| --- | --- | --- | --- | ---: |",
    ])
    for c in summary["data_quality"]["checks"]:
        lines.append(f"| `{c['layer']}` | `{c['table_name']}` | `{c['check_name']}` | **{c['status']}** | {c['failed_count']} |")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the E-Commerce ETL pipeline end-to-end.")
    parser.add_argument("--backend", choices=["postgres", "sqlite"], default=None)
    parser.add_argument("--mode", choices=["raw", "sample", "uploaded"], default=None)
    parser.add_argument("--full-reload", action="store_true", help="Disable watermark file skipping.")
    parser.add_argument("--skip-gold", action="store_true", help="Stop after Silver (when dbt builds Gold).")
    args = parser.parse_args()

    overrides: Dict[str, Any] = {}
    if args.backend:
        overrides["db_backend"] = args.backend
    if args.mode:
        overrides["data_source_mode"] = args.mode
    settings = get_settings(**overrides)

    run_pipeline(settings=settings, incremental=not args.full_reload, build_gold=not args.skip_gold)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
