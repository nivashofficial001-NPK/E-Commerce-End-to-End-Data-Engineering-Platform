"""CLI script to validate source CSV files for the active DATA_SOURCE_MODE."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
if str(BASE_DIR) not in sys.path:
    sys.path.insert(0, str(BASE_DIR))

from config.settings import get_settings
from ingestion.validation.file_validator import validate_source_directory


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate Olist source CSV datasets.")
    parser.add_argument("--mode", choices=["raw", "sample", "uploaded"], default=None)
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()

    settings = get_settings(data_source_mode=args.mode) if args.mode else get_settings()
    report = validate_source_directory(settings.active_source_dir, settings.data_source_mode)

    print(f"Dataset validation | mode={report.data_source_mode} | dir={report.source_dir}")
    print(f"Synthetic data: {report.is_synthetic}")
    for w in report.warnings:
        print(f"  [WARNING] {w}")

    for item in report.file_results:
        status = "OK" if item.is_valid else "FAIL"
        print(f"  [{status}] {item.filename} ({item.row_count} rows, {item.file_size_bytes} bytes)")
        for err in item.errors:
            print(f"         -> {err}")

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report.to_dict(), indent=2), encoding="utf-8")

    return 0 if report.all_valid else 1


if __name__ == "__main__":
    raise SystemExit(main())
