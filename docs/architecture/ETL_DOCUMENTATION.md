# ETL Pipeline Documentation

## Stage-by-Stage Data Flow

1. **Source Validation (`ingestion/validation/file_validator.py`)**
   - Verifies all 9 expected CSVs exist, are non-empty, readable UTF-8, and contain every required column.
   - Blocks mixing synthetic demo files into `data/raw/`.
2. **Streaming Extraction (`ingestion/extract/csv_extractor.py`)**
   - Streams rows in bounded chunks (`ETL_BATCH_SIZE=5000`) to avoid loading large files (such as Olist's 1M+ row geolocation CSV) into memory at once.
   - Computes file-level SHA-256 checksums and canonical row-level `_row_hash` values.
3. **Incremental Idempotent Bronze Load (`ingestion/load/bronze_loader.py`)**
   - Compares each file's SHA-256 hash against `audit.ingestion_watermarks`. Unchanged files are skipped immediately.
   - Changed/new files are inserted in batches using `ON CONFLICT (_row_hash) DO NOTHING` (PostgreSQL) / `INSERT OR IGNORE` (SQLite).
4. **Silver Cleaning & Quarantine (`transformations/silver/silver_transformer.py`)**
   - Normalizes strings, 5-digit zip prefixes, 2-letter Brazilian state codes, timestamps, integers, and decimals.
   - Maps missing `product_category_name` to `'unknown'` and corrects Olist's historic `*_lenght` column typos.
   - Aggregates geolocation samples by `zip_code_prefix` (`AVG(lat)`, `AVG(lng)`, `sample_count`).
   - Enforces foreign keys (`orders -> customers`, `order_items -> orders/products/sellers`, `payments -> orders`, `reviews -> orders`).
   - Quarantines every rejected row into `audit.rejected_records` and `data/rejected/<batch_id>_rejected.jsonl`.
5. **Gold Star Schema (`dbt_project/` or `transformations/gold/gold_builder.py`)**
   - Populates 5 dimensions and 4 fact tables with documented grains and zero duplicate keys.
6. **Data Quality & Audit Report (`ingestion/validation/data_quality.py`, `scripts/run_pipeline.py`)**
   - Runs 14 automated SQL assertions and persists results in `audit.data_quality_results`.
   - Saves execution reports to `reports/latest_report.json` and `reports/latest_report.md`.
