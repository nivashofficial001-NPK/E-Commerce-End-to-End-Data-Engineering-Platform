-- Fails if any order item points to a missing order in fact_orders.
SELECT oi.order_id, oi.order_item_id
FROM {{ ref('fact_order_items') }} oi
LEFT JOIN {{ ref('fact_orders') }} fo
    ON oi.order_id = fo.order_id
WHERE fo.order_id IS NULL
