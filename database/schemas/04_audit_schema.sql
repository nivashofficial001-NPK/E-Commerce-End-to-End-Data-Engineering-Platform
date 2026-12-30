-- ============================================================================
-- AUDIT SCHEMA (PostgreSQL 16)
-- Tracks pipeline execution history, incremental watermarks, DQ checks,
-- and quarantined/rejected records with explicit reasons.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.pipeline_runs (
    batch_id VARCHAR(64) PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status VARCHAR(24) NOT NULL,             -- RUNNING | SUCCESS | FAILED
    data_source_mode VARCHAR(16) NOT NULL,   -- raw | sample
    is_synthetic BOOLEAN NOT NULL DEFAULT FALSE,
    records_read INTEGER NOT NULL DEFAULT 0,
    records_loaded_bronze INTEGER NOT NULL DEFAULT 0,
    records_skipped_existing INTEGER NOT NULL DEFAULT 0,
    records_loaded_silver INTEGER NOT NULL DEFAULT 0,
    records_rejected INTEGER NOT NULL DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS audit.ingestion_watermarks (
    dataset_name VARCHAR(64) PRIMARY KEY,
    source_file TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    last_batch_id VARCHAR(64) NOT NULL,
    last_row_count INTEGER NOT NULL DEFAULT 0,
    last_ingested_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS audit.data_quality_results (
    check_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES audit.pipeline_runs (batch_id),
    layer VARCHAR(16) NOT NULL,              -- bronze | silver | gold
    table_name VARCHAR(128) NOT NULL,
    check_name VARCHAR(128) NOT NULL,
    status VARCHAR(16) NOT NULL,             -- PASS | FAIL | WARN
    failed_count INTEGER NOT NULL DEFAULT 0,
    details TEXT,
    checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_audit_dq_batch ON audit.data_quality_results (batch_id);

CREATE TABLE IF NOT EXISTS audit.rejected_records (
    reject_id BIGSERIAL PRIMARY KEY,
    batch_id VARCHAR(64) NOT NULL REFERENCES audit.pipeline_runs (batch_id),
    stage VARCHAR(32) NOT NULL,
    table_name VARCHAR(128) NOT NULL,
    rejection_reason TEXT NOT NULL,
    raw_record_json TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_audit_reject_batch ON audit.rejected_records (batch_id);
