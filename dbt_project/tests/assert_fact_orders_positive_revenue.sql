-- Fails if any fact_orders row has negative revenue or payment totals.
SELECT order_id, items_revenue, freight_total, payment_total
FROM {{ ref('fact_orders') }}
WHERE items_revenue < 0
   OR freight_total < 0
   OR payment_total < 0
