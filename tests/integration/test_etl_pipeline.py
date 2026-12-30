"""Integration tests executing full Bronze -> Silver -> Gold -> Audit ETL on SQLite."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from config.settings import get_settings
from ingestion.load.db import DatabaseAdapter
from ingestion.logger import close_file_handlers
from scripts.generate_sample_data import generate_sample_dataset
from scripts.run_pipeline import run_pipeline


class TestEndToEndPipelineIntegration(unittest.TestCase):
    def test_full_etl_idempotency_and_quality_quarantine(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sample_dir = root / "sample"
            generate_sample_dataset(
                sample_dir,
                num_orders=50,
                num_customers=40,
                num_products=20,
                num_sellers=8,
                seed=99,
                inject_quality_issues=True,
            )

            settings = get_settings(
                db_backend="sqlite",
                sqlite_data_dir=root / "dw",
                data_source_mode="sample",
                sample_dir=sample_dir,
                rejected_dir=root / "rejected",
                log_dir=root / "logs",
                reports_dir=root / "reports",
                etl_batch_size=15,  # exercise multi-chunk batching
                etl_incremental=True,
            )

            try:
                # First run: ingests everything, rejects injected dirty records, passes DQ
                run1 = run_pipeline(settings=settings)
                self.assertEqual(run1["status"], "SUCCESS")
                self.assertEqual(run1["data_quality"]["failed"], 0)
                self.assertGreaterEqual(run1["silver"]["records_rejected"], 4)
                self.assertEqual(run1["gold_counts"]["gold.fact_orders"], 50)
                self.assertEqual(run1["gold_counts"]["gold.dim_customers"], 40)
                self.assertTrue(Path(run1["silver"]["rejected_file"]).is_file())

                # Second run: incremental watermarks skip all 9 unchanged files, zero duplicates
                run2 = run_pipeline(settings=settings)
                self.assertEqual(run2["status"], "SUCCESS")
                self.assertEqual(len(run2["bronze"]["files_skipped_unchanged"]), 9)
                self.assertEqual(run2["bronze"]["records_inserted"], 0)
                self.assertEqual(run2["gold_counts"], run1["gold_counts"])

                # Verify DB state directly (no duplicate rows in Bronze, Silver, or Gold)
                with DatabaseAdapter(settings) as db:
                    self.assertEqual(db.fetchone("SELECT COUNT(*) FROM gold.fact_orders")[0], 50)
                    self.assertEqual(db.fetchone("SELECT COUNT(DISTINCT order_id) FROM gold.fact_orders")[0], 50)
                    self.assertEqual(db.fetchone("SELECT COUNT(*) FROM audit.pipeline_runs")[0], 2)
                    self.assertGreaterEqual(db.fetchone("SELECT COUNT(*) FROM audit.rejected_records")[0], 4)
                    # Ensure synthetic flag is preserved on Bronze rows
                    self.assertEqual(db.fetchone("SELECT MIN(_is_synthetic) FROM bronze.raw_orders")[0], 1)
            finally:
                close_file_handlers("etl.")


if __name__ == "__main__":
    unittest.main()
