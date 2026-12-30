WITH bounds AS (
    SELECT
        COALESCE(MIN(DATE(order_purchase_timestamp)), CURRENT_DATE) - INTERVAL '7 days' AS min_date,
        COALESCE(MAX(DATE(order_purchase_timestamp)), CURRENT_DATE) + INTERVAL '30 days' AS max_date
    FROM {{ ref('stg_orders') }}
),
date_series AS (
    SELECT GENERATE_SERIES(min_date::DATE, max_date::DATE, '1 day'::INTERVAL)::DATE AS full_date
    FROM bounds
)
SELECT
    TO_CHAR(full_date, 'YYYYMMDD')::INTEGER AS date_key,
    full_date,
    EXTRACT(YEAR FROM full_date)::INTEGER AS year,
    EXTRACT(QUARTER FROM full_date)::INTEGER AS quarter,
    EXTRACT(MONTH FROM full_date)::INTEGER AS month,
    TRIM(TO_CHAR(full_date, 'Month')) AS month_name,
    TO_CHAR(full_date, 'YYYY-MM') AS year_month,
    EXTRACT(DAY FROM full_date)::INTEGER AS day,
    EXTRACT(ISODOW FROM full_date)::INTEGER AS day_of_week,
    TRIM(TO_CHAR(full_date, 'Day')) AS day_name,
    EXTRACT(ISODOW FROM full_date) IN (6, 7) AS is_weekend
FROM date_series
