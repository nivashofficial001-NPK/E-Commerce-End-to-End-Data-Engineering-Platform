"""Validate presence, schema, readability, and isolation of source CSV files."""

from __future__ import annotations

import csv
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional

from config.settings import get_expected_datasets


@dataclass
class FileValidationResult:
    dataset_name: str
    filename: str
    filepath: Path
    exists: bool
    is_valid: bool
    row_count: int = 0
    file_size_bytes: int = 0
    missing_columns: List[str] = field(default_factory=list)
    extra_columns: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)


@dataclass
class DatasetValidationReport:
    source_dir: Path
    data_source_mode: str
    is_synthetic: bool
    all_valid: bool
    file_results: List[FileValidationResult]
    warnings: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, object]:
        return {
            "source_dir": str(self.source_dir),
            "data_source_mode": self.data_source_mode,
            "is_synthetic": self.is_synthetic,
            "all_valid": self.all_valid,
            "warnings": self.warnings,
            "files": [
                {
                    "dataset_name": r.dataset_name,
                    "filename": r.filename,
                    "exists": r.exists,
                    "is_valid": r.is_valid,
                    "row_count": r.row_count,
                    "file_size_bytes": r.file_size_bytes,
                    "missing_columns": r.missing_columns,
                    "extra_columns": r.extra_columns,
                    "errors": r.errors,
                }
                for r in self.file_results
            ],
        }


def _count_rows_and_header(filepath: Path) -> tuple[List[str], int]:
    """Stream CSV file once to capture headers and row count with low memory."""
    with filepath.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = [col.strip().lstrip("\ufeff") for col in next(reader)]
        except StopIteration:
            return [], 0
        row_count = sum(1 for _ in reader)
    return header, row_count


def validate_source_directory(
    source_dir: Path,
    data_source_mode: str,
    expected_datasets: Optional[Dict[str, Dict[str, object]]] = None,
) -> DatasetValidationReport:
    """Validate all 9 expected CSV files inside `source_dir`.

    Enforces strict separation between Kaggle `raw` data and synthetic `sample` data.
    """
    if data_source_mode not in {"raw", "sample", "uploaded"}:
        raise ValueError(f"Invalid data_source_mode: {data_source_mode!r}")

    datasets = expected_datasets or get_expected_datasets()
    warnings: List[str] = []
    results: List[FileValidationResult] = []

    manifest_path = source_dir / "SAMPLE_DATA_MANIFEST.json"
    manifest_is_synthetic = False
    if manifest_path.is_file():
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            manifest_is_synthetic = bool(manifest.get("is_synthetic", False))
        except Exception:
            warnings.append(f"Could not parse manifest file: {manifest_path}")

    if data_source_mode == "raw" and manifest_is_synthetic:
        warnings.append(
            "CRITICAL: Synthetic manifest detected inside raw data directory. Refusing to mix datasets."
        )
        return DatasetValidationReport(
            source_dir=source_dir,
            data_source_mode=data_source_mode,
            is_synthetic=True,
            all_valid=False,
            file_results=[],
            warnings=warnings,
        )

    is_synthetic = data_source_mode == "sample"
    if is_synthetic:
        warnings.append("Running with SYNTHETIC demonstration data (NOT official Kaggle Olist data).")
    elif data_source_mode == "uploaded":
        warnings.append("Running with USER-UPLOADED CSV files (isolated in data/uploaded/).")

    for dataset_name, spec in datasets.items():
        filename = str(spec["filename"])
        required_cols = [str(c) for c in spec["required_columns"]]
        filepath = source_dir / filename

        if not filepath.is_file():
            results.append(
                FileValidationResult(
                    dataset_name=dataset_name,
                    filename=filename,
                    filepath=filepath,
                    exists=False,
                    is_valid=False,
                    errors=[f"Missing required CSV file: {filename}"],
                )
            )
            continue

        file_size = filepath.stat().st_size
        if file_size == 0:
            results.append(
                FileValidationResult(
                    dataset_name=dataset_name,
                    filename=filename,
                    filepath=filepath,
                    exists=True,
                    is_valid=False,
                    file_size_bytes=0,
                    errors=["File is empty (0 bytes)."],
                )
            )
            continue

        try:
            header, row_count = _count_rows_and_header(filepath)
        except Exception as exc:
            results.append(
                FileValidationResult(
                    dataset_name=dataset_name,
                    filename=filename,
                    filepath=filepath,
                    exists=True,
                    is_valid=False,
                    file_size_bytes=file_size,
                    errors=[f"Failed to read CSV: {exc}"],
                )
            )
            continue

        header_set = set(header)
        missing = [c for c in required_cols if c not in header_set]
        extra = [c for c in header if c not in set(required_cols)]
        errors: List[str] = []
        if missing:
            errors.append(f"Missing required columns: {missing}")
        if row_count == 0:
            errors.append("CSV contains header only and 0 data rows.")

        results.append(
            FileValidationResult(
                dataset_name=dataset_name,
                filename=filename,
                filepath=filepath,
                exists=True,
                is_valid=not errors,
                row_count=row_count,
                file_size_bytes=file_size,
                missing_columns=missing,
                extra_columns=extra,
                errors=errors,
            )
        )

    all_valid = bool(results) and all(r.is_valid for r in results)
    return DatasetValidationReport(
        source_dir=source_dir,
        data_source_mode=data_source_mode,
        is_synthetic=is_synthetic,
        all_valid=all_valid,
        file_results=results,
        warnings=warnings,
    )
