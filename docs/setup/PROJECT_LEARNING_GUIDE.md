# Project Learning Guide (Tamil + English)

இந்த guide, இந்த E-Commerce Data Engineering project-ல உள்ள முக்கிய concepts-ஐ எளிய **தமிழ் + English**-ல புரிய வைக்கும்.

---

## 1. Medallion Architecture (Bronze → Silver → Gold)

- **Bronze Layer (Raw Data / மூலத் தரவு):**
  - CSV file-லிருந்து வரும் original data-ஐ எதையும் மாற்றாமல் அப்படியே store பண்ணுவோம்.
  - கூடவே `_batch_id`, `_source_file`, `_ingested_at`, `_row_hash`, `_is_synthetic` metadata சேர்ப்போம்.
  - *ஏன் முக்கியம்?* நாளைக்கு cleaning logic-ல bug கண்டுபிடிச்சா, மறுபடியும் Bronze-லிருந்து re-process பண்ணலாம்!

- **Silver Layer (Cleaned Data / சுத்தம் செய்யப்பட்ட தரவு):**
  - Duplicates remove பண்ணுறது, blank spaces trim பண்ணுறது, dates/numbers correct data type-க்கு மாத்துறது, foreign key check பண்ணுறது இங்க நடக்கும்.
  - Invalid rows (உதாரணம்: negative payment `-25.00`, score `9`) delete பண்ணாமல் `audit.rejected_records` மற்றும் `data/rejected/` file-ல **quarantine** பண்ணுவோம்.

- **Gold Layer (Star Schema / Analytics தரவு):**
  - Dashboard-க்கும் business reporting-க்கும் ready-ஆ இருக்கிற **Dimensions** (`dim_customers`, `dim_products`, `dim_sellers`, `dim_date`, `dim_geolocation`) மற்றும் **Facts** (`fact_orders`, `fact_order_items`, `fact_payments`, `fact_reviews`).

---

## 2. Star Schema & Fact Grain

- **Dimension Table:** "Who, What, Where, When" details (Customer city/state, Product category, Date).
- **Fact Table:** Measurable business events (Order revenue, freight, payment value, review score).
- **Grain:** ஒரு Fact table-ல **ஒரு row எதைக் குறிக்குது** என்பது.
  - `fact_orders`: 1 row = 1 unique order.
  - `fact_order_items`: 1 row = 1 line item in an order.
  - Grain clear-ஆ இருந்தா, `SUM(revenue)` double-count ஆகாது!

---

## 3. Idempotency & Incremental Loading

- **Idempotency:** ஒரே pipeline-ஐ 2 முறை அல்லது 10 முறை run பண்ணாலும் **duplicate business records வரக் கூடாது**.
  - Bronze-ல `_row_hash` (SHA-256) unique constraint வச்சு இதை enforce பண்றோம்.
- **Incremental Loading:** File மாறலைன்னா, திரும்பவும் எல்லா rows-ஐ read பண்ணாமல் `audit.ingestion_watermarks` SHA-256 check பண்ணி **skip** பண்ணிடுவோம்.

---

## 4. Apache Airflow vs dbt

- **Apache Airflow (`ecommerce_data_pipeline`):** *Traffic Police / Orchestrator*. எந்த task எப்போது, எந்த order-ல run ஆகணும், fail ஆனா retry எப்படி பண்ணணும்னு control பண்ணும்.
- **dbt Core (`ecommerce_dbt`):** *SQL Transformation Engine*. Silver table-லிருந்து clean SQL models எழுதி Gold tables உருவாக்கும் + automated data tests (`unique`, `not_null`, `relationships`) run பண்ணும்.

---

## 5. Security Best Practices

- Password-களை code-ல **ஒருபோதும் hardcode பண்ணக் கூடாது** → `.env` environment variables use பண்ணுவோம்.
- `.env` மற்றும் `profiles.yml` files `.gitignore`-ல இருக்கும் → GitHub-க்கு leak ஆகாது.
- Metabase-க்கு read-only `bi_reader` user மட்டும் குடுப்போம் (Gold schema `SELECT` மட்டும்).

---

## 6. Quick Practice Commands

```bash
python scripts/generate_sample_data.py
python scripts/validate_dataset.py --mode sample
python scripts/run_pipeline.py --backend sqlite --mode sample
python scripts/verify_dashboard_queries.py --backend sqlite
python -m unittest discover -s tests -v
```
