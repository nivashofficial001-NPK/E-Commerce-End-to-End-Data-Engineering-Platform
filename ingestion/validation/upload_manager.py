"""Secure handler for user-uploaded CSV datasets.

Validates filenames against an explicit allowlist of the 9 expected Olist CSV
filenames, blocks path traversal, enforces UTF-8 CSV headers/required columns
and file size limits, and isolates uploads inside `data/uploaded/` so user
uploads never mix with synthetic demo data (`data/sample/`) or Kaggle raw data
(`data/raw/`).
"""

from __future__ import annotations

import csv
import io
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from config.settings import get_expected_datasets
from ingestion.extract.csv_extractor import compute_file_sha256
from ingestion.validation.file_validator import validate_source_directory

MAX_UPLOAD_FILE_BYTES = 50 * 1024 * 1024  # 50 MB per CSV safety cap


@dataclass
class UploadFileOutcome:
    filename: str
    accepted: bool
    row_count: int = 0
    size_bytes: int = 0
    error: Optional[str] = None


@dataclass
class UploadBatchOutcome:
    saved: List[UploadFileOutcome] = field(default_factory=list)
    rejected: List[UploadFileOutcome] = field(default_factory=list)
    all_expected_ready: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "saved": [x.__dict__ for x in self.saved],
            "rejected": [x.__dict__ for x in self.rejected],
            "all_expected_ready": self.all_expected_ready,
        }


def get_allowed_files() -> Dict[str, Dict[str, Any]]:
    """Return mapping of allowed exact CSV filename -> dataset spec."""
    mapping: Dict[str, Dict[str, Any]] = {}
    for dataset_name, spec in get_expected_datasets().items():
        fname = str(spec["filename"])
        mapping[fname] = {
            "dataset_name": dataset_name,
            "filename": fname,
            "required_columns": [str(c) for c in spec["required_columns"]],
        }
    return mapping


def _sanitize_filename(raw_name: str) -> str:
    """Reject directory traversal and return strict basename."""
    if not raw_name or "\x00" in raw_name:
        raise ValueError("Empty or invalid filename.")
    if "/" in raw_name or "\\" in raw_name or ".." in raw_name:
        raise ValueError(f"Path traversal or directory separators not allowed: {raw_name!r}")
    return Path(raw_name).name.strip()


def validate_and_save_upload(
    uploaded_dir: Path,
    raw_filename: str,
    content_bytes: bytes,
    max_bytes: int = MAX_UPLOAD_FILE_BYTES,
) -> UploadFileOutcome:
    """Validate one uploaded CSV payload against allowlist & required schema, then save atomically."""
    try:
        filename = _sanitize_filename(raw_filename)
    except ValueError as exc:
        return UploadFileOutcome(filename=str(raw_filename), accepted=False, error=str(exc))

    allowed = get_allowed_files()
    if filename not in allowed:
        return UploadFileOutcome(
            filename=filename,
            accepted=False,
            error=(
                f"Unexpected filename '{filename}'. "
                f"Must be one of the 9 expected Olist CSV files."
            ),
        )

    size_bytes = len(content_bytes)
    if size_bytes == 0:
        return UploadFileOutcome(filename=filename, accepted=False, error="Uploaded file is empty (0 bytes).")
    if size_bytes > max_bytes:
        return UploadFileOutcome(
            filename=filename,
            accepted=False,
            size_bytes=size_bytes,
            error=f"File exceeds maximum allowed size ({max_bytes // (1024 * 1024)} MB).",
        )

    try:
        text = content_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return UploadFileOutcome(
            filename=filename,
            accepted=False,
            size_bytes=size_bytes,
            error="File must be UTF-8 encoded CSV.",
        )

    reader = csv.reader(io.StringIO(text, newline=""))
    try:
        header = [col.strip().lstrip("\ufeff") for col in next(reader)]
    except StopIteration:
        return UploadFileOutcome(
            filename=filename,
            accepted=False,
            size_bytes=size_bytes,
            error="CSV contains no header row.",
        )
    except csv.Error as exc:
        return UploadFileOutcome(
            filename=filename,
            accepted=False,
            size_bytes=size_bytes,
            error=f"Malformed CSV content: {exc}",
        )

    required_cols = allowed[filename]["required_columns"]
    missing = [col for col in required_cols if col not in set(header)]
    if missing:
        return UploadFileOutcome(
            filename=filename,
            accepted=False,
            size_bytes=size_bytes,
            error=f"Missing required columns: {missing}",
        )

    row_count = sum(1 for row in reader if any(cell.strip() for cell in row))
    if row_count == 0:
        return UploadFileOutcome(
            filename=filename,
            accepted=False,
            size_bytes=size_bytes,
            error="CSV contains header only and 0 data rows.",
        )

    uploaded_dir.mkdir(parents=True, exist_ok=True)
    dest = uploaded_dir / filename
    tmp = uploaded_dir / f".{filename}.tmp"
    tmp.write_bytes(content_bytes)
    tmp.replace(dest)

    return UploadFileOutcome(
        filename=filename,
        accepted=True,
        row_count=row_count,
        size_bytes=size_bytes,
    )


def get_upload_status(uploaded_dir: Path) -> Dict[str, Any]:
    """Inspect `data/uploaded/` and return checklist for all 9 expected Olist CSV files."""
    allowed = get_allowed_files()
    items: List[Dict[str, Any]] = []
    uploaded_count = 0

    validation = validate_source_directory(uploaded_dir, "uploaded") if uploaded_dir.is_dir() else None
    val_by_name = {r.filename: r for r in validation.file_results} if validation else {}

    for fname, spec in allowed.items():
        fp = uploaded_dir / fname
        vr = val_by_name.get(fname)
        exists = fp.is_file()
        if exists:
            uploaded_count += 1
        items.append(
            {
                "dataset_name": spec["dataset_name"],
                "filename": fname,
                "required_columns": spec["required_columns"],
                "uploaded": exists,
                "is_valid": bool(vr.is_valid) if vr else False,
                "row_count": int(vr.row_count) if vr else 0,
                "file_size_bytes": int(vr.file_size_bytes) if vr else 0,
                "sha256_prefix": compute_file_sha256(fp)[:12] if exists else None,
                "errors": list(vr.errors) if vr else (["Not uploaded yet"] if not exists else []),
            }
        )

    ready_to_run = bool(validation and validation.all_valid)
    return {
        "uploaded_dir": str(uploaded_dir),
        "expected_count": len(allowed),
        "uploaded_count": uploaded_count,
        "ready_to_run": ready_to_run,
        "files": items,
    }


def clear_uploaded_workspace(uploaded_dir: Path, uploaded_dw_dir: Path | None = None) -> Dict[str, int]:
    """Remove uploaded CSV files and optionally reset isolated uploaded SQLite warehouse."""
    removed_files = 0
    if uploaded_dir.is_dir():
        for item in uploaded_dir.iterdir():
            if item.is_file() and item.name != ".gitkeep":
                item.unlink()
                removed_files += 1
    removed_db = 0
    if uploaded_dw_dir and uploaded_dw_dir.is_dir():
        for item in uploaded_dw_dir.iterdir():
            if item.is_file():
                item.unlink()
                removed_db += 1
        try:
            shutil.rmtree(uploaded_dw_dir, ignore_errors=True)
        except Exception:
            pass
    return {"removed_csv_files": removed_files, "removed_db_files": removed_db}
