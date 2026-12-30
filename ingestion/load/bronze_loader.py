"""Incremental, idempotent Bronze layer CSV loader with audit tracking."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

from config.settings import Settings, get_expected_datasets
from ingestion.exceptions import IngestionError
from ingestion.extract.csv_extractor import compute_file_sha256, compute_row_hash, iter_csv_batches
from ingestion.load.db import DatabaseAdapter
from ingestion.logger import get_logger

BRONZE_TABLE_MAP: Dict[str, str] = {
    "customers": "bronze.raw_customers",
    "orders": "bronze.raw_orders",
    "order_items": "bronze.raw_order_items",
    "order_payments": "bronze.raw_payments",
    "order_reviews": "bronze.raw_reviews",
    "products": "bronze.raw_products",
    "sellers": "bronze.raw_sellers",
    "geolocation": "bronze.raw_geolocation",
    "category_translation": "bronze.raw_category_translation",
}


@dataclass
class BronzeLoadStats:
    batch_id: str
    records_read: int = 0
    records_inserted: int = 0
    records_skipped_existing: int = 0
    files_skipped_unchanged: List[str] = field(default_factory=list)
    per_table: Dict[str, Dict[str, int]] = field(default_factory=dict)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def load_bronze_layer(
    db: DatabaseAdapter,
    settings: Settings,
    batch_id: str,
    incremental: bool | None = None,
) -> BronzeLoadStats:
    """Stream source CSVs into Bronze schema idempotently and incrementally.

    Incremental behavior:
      1. Computes file SHA-256; if unchanged since last successful watermark in
         `audit.ingestion_watermarks` (and incremental=True), skips reading the file.
      2. For new/changed files, computes deterministic `_row_hash` per row and
         executes `ON CONFLICT (_row_hash) DO NOTHING`, guaranteeing zero duplicate
         Bronze rows even if the same file is modified and reprocessed.
    """
    logger = get_logger("etl.bronze", log_dir=settings.log_dir, level=settings.log_level)
    use_incremental = settings.etl_incremental if incremental is None else incremental
    datasets = get_expected_datasets()
    stats = BronzeLoadStats(batch_id=batch_id)
    ingested_at = _utc_now_iso()
    is_synthetic = (1 if settings.is_synthetic_mode else 0) if db.backend == "sqlite" else settings.is_synthetic_mode

    for dataset_name, spec in datasets.items():
        table = BRONZE_TABLE_MAP[dataset_name]
        filename = str(spec["filename"])
        columns = [str(c) for c in spec["required_columns"]]
        filepath: Path = settings.active_source_dir / filename

        if not filepath.is_file():
            raise IngestionError(f"Expected source file missing during Bronze load: {filepath}")

        file_sha = compute_file_sha256(filepath)
        if use_incremental:
            wm = db.fetchone(
                "SELECT file_sha256, last_row_count FROM audit.ingestion_watermarks WHERE dataset_name = %s",
                (dataset_name,),
            )
            if wm and wm[0] == file_sha:
                logger.info(
                    "Incremental skip: %s unchanged (sha256=%s..., rows=%s)",
                    filename,
                    file_sha[:12],
                    wm[1],
                )
                stats.files_skipped_unchanged.append(filename)
                stats.per_table[table] = {"read": 0, "inserted": 0, "skipped": int(wm[1])}
                continue

        all_cols = columns + ["_batch_id", "_source_file", "_ingested_at", "_row_hash", "_is_synthetic"]
        placeholders = ", ".join(["%s"] * len(all_cols))
        col_list = ", ".join(all_cols)
        if db.backend == "postgres":
            insert_sql = f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) ON CONFLICT (_row_hash) DO NOTHING"
        else:
            insert_sql = f"INSERT OR IGNORE INTO {table} ({col_list}) VALUES ({placeholders})"

        table_read = 0
        table_inserted = 0
        try:
            with db.transaction():
                for chunk in iter_csv_batches(filepath, columns, batch_size=settings.etl_batch_size):
                    rows_to_insert = []
                    for row in chunk:
                        row_hash = compute_row_hash(dataset_name, row, columns)
                        values = [row.get(c, "") for c in columns] + [
                            batch_id,
                            filename,
                            ingested_at,
                            row_hash,
                            is_synthetic,
                        ]
                        rows_to_insert.append(values)
                    table_read += len(rows_to_insert)
                    inserted = db.executemany(insert_sql, rows_to_insert)
                    if inserted and inserted > 0:
                        table_inserted += inserted

                if db.backend == "postgres":
                    wm_sql = (
                        "INSERT INTO audit.ingestion_watermarks "
                        "(dataset_name, source_file, file_sha256, last_batch_id, last_row_count, last_ingested_at) "
                        "VALUES (%s, %s, %s, %s, %s, %s) "
                        "ON CONFLICT (dataset_name) DO UPDATE SET "
                        "source_file = EXCLUDED.source_file, file_sha256 = EXCLUDED.file_sha256, "
                        "last_batch_id = EXCLUDED.last_batch_id, last_row_count = EXCLUDED.last_row_count, "
                        "last_ingested_at = EXCLUDED.last_ingested_at"
                    )
                else:
                    wm_sql = (
                        "INSERT INTO audit.ingestion_watermarks "
                        "(dataset_name, source_file, file_sha256, last_batch_id, last_row_count, last_ingested_at) "
                        "VALUES (%s, %s, %s, %s, %s, %s) "
                        "ON CONFLICT (dataset_name) DO UPDATE SET "
                        "source_file = excluded.source_file, file_sha256 = excluded.file_sha256, "
                        "last_batch_id = excluded.last_batch_id, last_row_count = excluded.last_row_count, "
                        "last_ingested_at = excluded.last_ingested_at"
                    )
                db.execute(wm_sql, (dataset_name, filename, file_sha, batch_id, table_read, ingested_at))
        except Exception as exc:
            raise IngestionError(f"Bronze load failed for {table} ({filename}): {exc}") from exc

        table_skipped = max(0, table_read - table_inserted)
        stats.records_read += table_read
        stats.records_inserted += table_inserted
        stats.records_skipped_existing += table_skipped
        stats.per_table[table] = {
            "read": table_read,
            "inserted": table_inserted,
            "skipped": table_skipped,
        }
        logger.info(
            "Loaded %s | read=%d inserted=%d skipped_dup=%d",
            table,
            table_read,
            table_inserted,
            table_skipped,
        )

    return stats
