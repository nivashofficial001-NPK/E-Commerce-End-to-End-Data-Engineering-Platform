"""Tests for user CSV upload validation, security checks, and isolated ETL execution."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from config.settings import get_settings
from ingestion.logger import close_file_handlers
from ingestion.validation.upload_manager import (
    clear_uploaded_workspace,
    get_upload_status,
    validate_and_save_upload,
)
from scripts.generate_sample_data import generate_sample_dataset
from scripts.run_pipeline import run_pipeline


class TestUserUploadPipeline(unittest.TestCase):
    def test_upload_security_and_schema_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            upload_dir = Path(tmp) / "uploaded"

            # Path traversal rejected
            r1 = validate_and_save_upload(upload_dir, "../olist_orders_dataset.csv", b"a,b\n1,2\n")
            self.assertFalse(r1.accepted)
            self.assertIn("Path traversal", r1.error or "")

            # Arbitrary filename rejected
            r2 = validate_and_save_upload(upload_dir, "arbitrary.csv", b"a,b\n1,2\n")
            self.assertFalse(r2.accepted)
            self.assertIn("Unexpected filename", r2.error or "")

            # Missing required columns rejected
            r3 = validate_and_save_upload(upload_dir, "olist_customers_dataset.csv", b"customer_id,wrong_col\n1,2\n")
            self.assertFalse(r3.accepted)
            self.assertIn("Missing required columns", r3.error or "")

            # Header-only CSV rejected
            r4 = validate_and_save_upload(
                upload_dir,
                "product_category_name_translation.csv",
                b"product_category_name,product_category_name_english\n",
            )
            self.assertFalse(r4.accepted)
            self.assertIn("0 data rows", r4.error or "")

            # Valid CSV accepted
            r5 = validate_and_save_upload(
                upload_dir,
                "product_category_name_translation.csv",
                b"product_category_name,product_category_name_english\ninformatica,computers\n",
            )
            self.assertTrue(r5.accepted)
            self.assertEqual(r5.row_count, 1)

    def test_upload_full_etl_and_incremental_single_file_reupload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            src_dir = root / "src"
            upload_dir = root / "uploaded"
            upload_dw = root / "uploaded_dw"

            manifest = generate_sample_dataset(
                src_dir,
                num_orders=25,
                num_customers=20,
                num_products=12,
                num_sellers=5,
                seed=77,
                inject_quality_issues=True,
            )

            # Upload all 9 CSVs through upload_manager
            for fname in manifest["file_row_counts"]:
                outcome = validate_and_save_upload(upload_dir, fname, (src_dir / fname).read_bytes())
                self.assertTrue(outcome.accepted, f"Failed saving {fname}: {outcome.error}")

            status = get_upload_status(upload_dir)
            self.assertTrue(status["ready_to_run"])
            self.assertEqual(status["uploaded_count"], 9)

            cfg = get_settings(
                db_backend="sqlite",
                sqlite_data_dir=upload_dw,
                data_source_mode="uploaded",
                uploaded_dir=upload_dir,
                rejected_dir=root / "rejected",
                log_dir=root / "logs",
                reports_dir=root / "reports",
            )

            try:
                run1 = run_pipeline(settings=cfg)
                self.assertEqual(run1["status"], "SUCCESS")
                self.assertEqual(run1["settings"]["data_source_mode"], "uploaded")
                self.assertFalse(run1["settings"]["is_synthetic_data"])
                self.assertEqual(run1["gold_counts"]["gold.fact_orders"], 25)
                self.assertEqual(run1["data_quality"]["failed"], 0)

                # Re-upload 1 modified CSV (append 1 valid new order referencing existing customer)
                cust_lines = (upload_dir / "olist_customers_dataset.csv").read_text(encoding="utf-8").splitlines()
                existing_cid = cust_lines[1].split(",")[0]
                orders_path = upload_dir / "olist_orders_dataset.csv"
                new_order_row = (
                    f"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa,{existing_cid},delivered,"
                    "2024-06-01 10:00:00,2024-06-01 12:00:00,2024-06-02 10:00:00,"
                    "2024-06-06 10:00:00,2024-06-15 10:00:00\n"
                )
                updated_bytes = orders_path.read_bytes() + new_order_row.encode("utf-8")
                reupload = validate_and_save_upload(upload_dir, "olist_orders_dataset.csv", updated_bytes)
                self.assertTrue(reupload.accepted)

                # Second run: skips 8 unchanged files, loads ONLY the 1 new row into Bronze & Gold
                run2 = run_pipeline(settings=cfg)
                self.assertEqual(run2["status"], "SUCCESS")
                self.assertEqual(len(run2["bronze"]["files_skipped_unchanged"]), 8)
                self.assertEqual(run2["bronze"]["records_inserted"], 1)
                self.assertEqual(run2["gold_counts"]["gold.fact_orders"], 26)
                self.assertEqual(run2["data_quality"]["failed"], 0)
            finally:
                close_file_handlers("etl.")

            cleared = clear_uploaded_workspace(upload_dir, upload_dw)
            self.assertEqual(cleared["removed_csv_files"], 9)
            self.assertFalse(upload_dw.exists())


if __name__ == "__main__":
    unittest.main()
