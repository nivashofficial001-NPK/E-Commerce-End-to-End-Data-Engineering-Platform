# Dataset Download & Isolation Guide

## Official Dataset

- **Name:** Brazilian E-Commerce Public Dataset by Olist
- **Source:** https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
- **License:** CC BY-NC-SA 4.0 (verify current terms on Kaggle)

> **Important:** This repository does **not** bundle or pretend to have downloaded the official Kaggle dataset. You may either download the real CSVs manually into `data/raw/` OR run the synthetic demonstration dataset generator into `data/sample/`.

## Option A: Manual Download (Real Olist Dataset)

1. Sign in to Kaggle and open: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
2. Click **Download** to download `archive.zip`.
3. Extract all 9 CSV files directly into `data/raw/`:
   - `olist_customers_dataset.csv`
   - `olist_orders_dataset.csv`
   - `olist_order_items_dataset.csv`
   - `olist_order_payments_dataset.csv`
   - `olist_order_reviews_dataset.csv`
   - `olist_products_dataset.csv`
   - `olist_sellers_dataset.csv`
   - `olist_geolocation_dataset.csv`
   - `product_category_name_translation.csv`
4. Set `DATA_SOURCE_MODE=raw` in `.env`.
5. Validate:
   ```bash
   python scripts/validate_dataset.py --mode raw
   ```

### Optional: Kaggle CLI Download

If you have configured your own `~/.kaggle/kaggle.json`:
```bash
pip install kaggle
kaggle datasets download -d olistbr/brazilian-ecommerce -p data/raw --unzip
python scripts/validate_dataset.py --mode raw
```

## Option B: Synthetic Demonstration Dataset (Offline)

When Kaggle access is unavailable:
```bash
python scripts/generate_sample_data.py
python scripts/validate_dataset.py --mode sample
```

This creates realistic, deterministic Olist-compatible CSVs inside `data/sample/` plus `SAMPLE_DATA_MANIFEST.json` marking them clearly as **synthetic demonstration data**.

## Strict Dataset Separation

- `DATA_SOURCE_MODE=raw` reads **only** from `data/raw/` and refuses to proceed if `SAMPLE_DATA_MANIFEST.json` with `"is_synthetic": true` is present.
- `DATA_SOURCE_MODE=sample` reads **only** from `data/sample/` and flags every loaded record with `_is_synthetic = TRUE` (or `1` on SQLite).
- Never copy sample files into `data/raw/`.
