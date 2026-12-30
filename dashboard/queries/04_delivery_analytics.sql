-- Dashboard 4: Delivery Analytics
-- Average Delivery Time & Late Delivery Percentage (Delivered Orders)
SELECT
    COUNT(*) AS delivered_orders,
    ROUND(AVG(delivery_time_days), 2) AS avg_delivery_days,
    SUM(CASE WHEN CAST(is_late_delivery AS INTEGER) = 1 THEN 1 ELSE 0 END) AS late_orders,
    ROUND(
        100.0 * SUM(CASE WHEN CAST(is_late_delivery AS INTEGER) = 1 THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS late_delivery_pct
FROM gold.fact_orders
WHERE order_status = 'delivered'
  AND delivery_time_days IS NOT NULL;

-- Order Status Distribution
SELECT
    order_status,
    COUNT(*) AS order_count,
    ROUND(100.0 * COUNT(*) / (SELECT COUNT(*) FROM gold.fact_orders), 2) AS pct_of_orders
FROM gold.fact_orders
GROUP BY order_status
ORDER BY order_count DESC;
