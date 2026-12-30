-- Grain: 1 row per (order_id, payment_sequential)
SELECT
    p.order_id,
    p.payment_sequential,
    o.customer_id,
    TO_CHAR(o.order_purchase_timestamp::DATE, 'YYYYMMDD')::INTEGER AS purchase_date_key,
    p.payment_type,
    p.payment_installments,
    p.payment_value
FROM {{ ref('stg_payments') }} p
INNER JOIN {{ ref('stg_orders') }} o
    ON p.order_id = o.order_id
