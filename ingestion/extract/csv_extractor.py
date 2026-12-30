"""Memory-efficient streaming CSV extractor with deterministic hashing."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path
from typing import Dict, Iterator, List


def compute_file_sha256(filepath: Path, chunk_size: int = 1024 * 1024) -> str:
    """Compute SHA-256 fingerprint of a file in streaming chunks."""
    digest = hashlib.sha256()
    with filepath.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def compute_row_hash(dataset_name: str, row: Dict[str, str], columns: List[str]) -> str:
    """Compute deterministic SHA-256 hash over ordered source columns."""
    canonical = json.dumps(
        [dataset_name, [row.get(col, "") for col in columns]],
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def iter_csv_batches(
    filepath: Path,
    columns: List[str],
    batch_size: int = 5000,
) -> Iterator[List[Dict[str, str]]]:
    """Stream rows from a CSV file in bounded-memory batches."""
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    with filepath.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        batch: List[Dict[str, str]] = []
        for raw_row in reader:
            cleaned_row = {
                col: (raw_row.get(col) if raw_row.get(col) is not None else "")
                for col in columns
            }
            batch.append(cleaned_row)
            if len(batch) >= batch_size:
                yield batch
                batch = []
        if batch:
            yield batch
