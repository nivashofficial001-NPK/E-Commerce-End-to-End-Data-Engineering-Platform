# Deployment Guide (Local Docker Compose)

## Prerequisites

- Windows 11 with WSL2 enabled (or Linux/macOS)
- Docker Desktop installed and running
- Minimum 8 GB free RAM (16 GB recommended)

## First-Time Deployment

1. Create your local environment file:
   ```powershell
   Copy-Item .env.example .env
   ```
2. Edit `.env` and replace every `change_me_*` password with strong random values.
3. Generate demo data (or place official Kaggle CSVs in `data/raw/` and set `DATA_SOURCE_MODE=raw`):
   ```powershell
   python scripts/generate_sample_data.py
   ```
4. Build and start services:
   ```powershell
   docker compose up -d --build
   ```
5. Check container health:
   ```powershell
   docker compose ps
   ```

## Local Service URLs (Bound to `127.0.0.1` Only)

| Service | URL | Notes |
| --- | --- | --- |
| PostgreSQL 16 | `127.0.0.1:5432` | `ecommerce_dw`, `airflow_metadata`, `metabase_app` |
| Apache Airflow UI | `http://127.0.0.1:8080` | Admin user from `.env` |
| Metabase OSS | `http://127.0.0.1:3000` | Connect `ecommerce_dw` with `bi_reader` |

## Safe Shutdown (Preserves Data Volumes)

```powershell
docker compose down
```

Only add `-v` (`docker compose down -v`) if you intentionally want to wipe all database volumes.
