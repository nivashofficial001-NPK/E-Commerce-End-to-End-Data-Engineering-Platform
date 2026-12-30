-- Grain: 1 row per unique order_id
WITH item_totals AS (
    SELECT
        order_id,
        COUNT(*) AS item_count,
        ROUND(COALESCE(SUM(price), 0)::NUMERIC, 2) AS items_revenue,
        ROUND(COALESCE(SUM(freight_value), 0)::NUMERIC, 2) AS freight_total,
        ROUND(COALESCE(SUM(total_item_value), 0)::NUMERIC, 2) AS order_total_value
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),
payment_totals AS (
    SELECT
        order_id,
        ROUND(COALESCE(SUM(payment_value), 0)::NUMERIC, 2) AS payment_total
    FROM {{ ref('stg_payments') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.customer_id,
    TO_CHAR(o.order_purchase_timestamp::DATE, 'YYYYMMDD')::INTEGER AS purchase_date_key,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_carrier_date,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    COALESCE(it.item_count, 0) AS item_count,
    COALESCE(it.items_revenue, 0) AS items_revenue,
    COALESCE(it.freight_total, 0) AS freight_total,
    COALESCE(it.order_total_value, 0) AS order_total_value,
    COALESCE(pt.payment_total, 0) AS payment_total,
    o.delivery_time_days,
    (o.order_status = 'delivered') AS is_delivered,
    o.is_late_delivery
FROM {{ ref('stg_orders') }} o
LEFT JOIN item_totals it
    ON o.order_id = it.order_id
LEFT JOIN payment_totals pt
    ON o.order_id = pt.order_id
