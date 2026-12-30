# System Architecture

## Overview

The E-Commerce End-to-End Data Engineering Platform implements a **Medallion Architecture (Bronze → Silver → Gold)** backed by a **Star Schema Data Warehouse** on PostgreSQL 16, orchestrated by Apache Airflow 2.10.5 (`LocalExecutor`), transformed analytically by dbt Core, tested automatically, and visualized in Metabase Open Source.

For offline/laptop execution without Docker, the Python ETL engine also supports `DB_BACKEND=sqlite`, attaching four separate SQLite database files as the `bronze`, `silver`, `gold`, and `audit` schemas so identical schema-qualified SQL runs locally.

## High-Level Architecture

<div align="center">
  <img src="system_architecture.svg" alt="E-Commerce End-to-End Data Engineering Platform — System Architecture" width="100%" />
</div>

```mermaid
flowchart TB
    subgraph Sources["Data Sources (Strictly Isolated Modes)"]
        RAW["Kaggle Olist CSVs\n(data/raw/)"]
        SYN["Synthetic Demo CSVs\n(data/sample/)"]
    end

    subgraph Ingestion["Python ETL Pipeline"]
        VAL["File & Schema Validator\n(ingestion/validation/)"]
        EXT["Chunked CSV Extractor\n(ingestion/extract/)"]
        LD["Idempotent DB Loader\n(ingestion/load/)"]
    end

    subgraph Warehouse["PostgreSQL 16 — ecommerce_dw"]
        BR["Bronze Schema\nRaw + Metadata + Batch ID"]
        SI["Silver Schema\nCleaned, Typed, Deduped"]
        GO["Gold Schema\nStar Schema (Dims + Facts)"]
        AU["Audit Schema\nRuns, Watermarks, DQ, Rejects"]
    end

    subgraph Analytics["Analytics & Transformation"]
        DBT["dbt Core (dbt-postgres)\nStaging + Marts + Tests"]
        MB["Metabase OSS\n5 BI Dashboards"]
    end

    subgraph Orch["Orchestration"]
        AF["Apache Airflow 2.10.5\nLocalExecutor\nDAG: ecommerce_data_pipeline"]
    end

    RAW --> VAL
    SYN --> VAL
    VAL --> EXT
    EXT --> LD
    LD --> BR
    BR --> SI
    SI --> DBT
    DBT --> GO
    SI --> GO
    VAL --> AU
    LD --> AU
    SI --> AU
    GO --> MB
    AF -. orchestrates .-> VAL
    AF -. orchestrates .-> EXT
    AF -. orchestrates .-> LD
    AF -. orchestrates .-> DBT
```

## Layer Responsibilities

| Layer | Schema | Purpose | Key Guarantees |
| --- | --- | --- | --- |
| **Bronze** | `bronze` | Immutable raw source snapshots | Stores original strings, `_batch_id`, `_source_file`, `_ingested_at`, `_row_hash`, `_is_synthetic` |
| **Silver** | `silver` | Conformed, cleaned operational entities | Trimmed strings, normalized UTC-like timestamps, typed numerics, deduplication, quarantine of bad rows |
| **Gold** | `gold` | Analytical star schema for BI | Surrogate/business keys, `dim_date`, foreign key integrity, documented grain, zero duplicates |
| **Audit** | `audit` | Observability & governance | Tracks pipeline runs, ingestion watermarks, data quality checks, and rejected records with reasons |

## Data Isolation Guarantee

- `DATA_SOURCE_MODE=raw` reads exclusively from `data/raw/`.
- `DATA_SOURCE_MODE=sample` reads exclusively from `data/sample/` and flags every Bronze row with `_is_synthetic = 1` (PostgreSQL `TRUE`) and `audit.pipeline_runs.data_source_mode = 'sample'`.
- The platform **never** merges raw and synthetic CSVs in the same run.

## Airflow Task Flow

```mermaid
flowchart LR
    T1["check_source_files"] --> T2["validate_source_files"]
    T2 --> T3["extract_data"]
    T3 --> T4["load_bronze"]
    T4 --> T5["transform_silver"]
    T5 --> T6["run_dbt_models"]
    T6 --> T7["validate_gold"]
    T7 --> T8["generate_pipeline_report"]
```

## Resource Optimization for a 16 GB Windows Laptop

- Single PostgreSQL 16 instance hosting three logical databases (`ecommerce_dw`, `airflow_metadata`, `metabase_app`) instead of three separate Postgres containers.
- Airflow `LocalExecutor` (no Celery, Redis, or Flower containers).
- Memory limits configured in `docker-compose.yml` so total stack stays comfortably within ~3.5–4.5 GB RAM.
- Streaming CSV reader with configurable `ETL_BATCH_SIZE` (default `5000` rows) avoids loading 1M+ row geolocation files completely into RAM.
