"""Unit tests for data cleaning and validation functions."""

from __future__ import annotations

import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from ingestion.validation.file_validator import validate_source_directory
from scripts.generate_sample_data import generate_sample_dataset
from transformations.cleaning.cleaners import (
    clean_id,
    clean_order_status,
    clean_payment_type,
    clean_state,
    clean_str,
    clean_zip,
    compute_delivery_metrics,
    parse_float,
    parse_int,
    parse_timestamp,
)


class TestCleaners(unittest.TestCase):
    def test_clean_str_and_id(self) -> None:
        self.assertEqual(clean_str("  Sao   Paulo  ", lowercase=True), "sao paulo")
        self.assertIsNone(clean_str("   "))
        self.assertEqual(clean_str("", default="unknown"), "unknown")
        self.assertEqual(clean_id("  ABC123 "), "abc123")

    def test_clean_zip(self) -> None:
        self.assertEqual(clean_zip("1310"), "01310")
        self.assertEqual(clean_zip("01310-100"), "01310")
        self.assertIsNone(clean_zip("abc"))

    def test_clean_state(self) -> None:
        self.assertEqual(clean_state("sp"), "SP")
        self.assertIsNone(clean_state("ZZ"))

    def test_parse_numeric_ranges(self) -> None:
        self.assertEqual(parse_int("5.0", min_value=1, max_value=5), 5)
        self.assertIsNone(parse_int("9", min_value=1, max_value=5))
        self.assertIsNone(parse_float("-25.00", min_value=0.0))
        self.assertEqual(parse_float("123.45", min_value=0.0), 123.45)

    def test_status_and_payment_domains(self) -> None:
        self.assertEqual(clean_order_status("Delivered"), "delivered")
        self.assertIsNone(clean_order_status("bogus_status"))
        self.assertEqual(clean_payment_type("credit_card"), "credit_card")
        self.assertIsNone(clean_payment_type("crypto_coin"))

    def test_delivery_metrics(self) -> None:
        purchase = parse_timestamp("2024-01-01 10:00:00")
        delivered_on_time = parse_timestamp("2024-01-06 10:00:00")
        delivered_late = parse_timestamp("2024-01-12 10:00:00")
        estimated = parse_timestamp("2024-01-10 10:00:00")

        days, late = compute_delivery_metrics(purchase, delivered_on_time, estimated)
        self.assertEqual(days, 5.0)
        self.assertFalse(late)

        days_late, late_flag = compute_delivery_metrics(purchase, delivered_late, estimated)
        self.assertEqual(days_late, 11.0)
        self.assertTrue(late_flag)

        # Impossible negative duration returns None
        days_neg, late_neg = compute_delivery_metrics(estimated, purchase, delivered_late)
        self.assertIsNone(days_neg)
        self.assertFalse(late_neg)


class TestFileValidator(unittest.TestCase):
    def test_valid_synthetic_directory_passes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sample_dir = Path(tmp) / "sample"
            generate_sample_dataset(sample_dir, num_orders=20, num_customers=15, num_products=10, num_sellers=5)
            report = validate_source_directory(sample_dir, "sample")
            self.assertTrue(report.all_valid)
            self.assertTrue(report.is_synthetic)
            self.assertEqual(len(report.file_results), 9)

    def test_refuses_synthetic_manifest_in_raw_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            raw_dir = Path(tmp) / "raw"
            generate_sample_dataset(raw_dir, num_orders=5, num_customers=5, num_products=5, num_sellers=3)
            report = validate_source_directory(raw_dir, "raw")
            self.assertFalse(report.all_valid)
            self.assertTrue(any("Synthetic manifest detected" in w for w in report.warnings))

    def test_missing_file_detected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            empty_dir = Path(tmp) / "empty"
            empty_dir.mkdir()
            report = validate_source_directory(empty_dir, "sample")
            self.assertFalse(report.all_valid)
            self.assertTrue(all(not r.exists for r in report.file_results))


if __name__ == "__main__":
    unittest.main()
