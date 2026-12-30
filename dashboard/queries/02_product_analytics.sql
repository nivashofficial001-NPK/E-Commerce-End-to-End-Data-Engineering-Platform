-- Dashboard 2: Product Analytics
-- Top 10 Selling Products by Revenue
SELECT
    p.product_id,
    p.category_name_en,
    COUNT(*) AS units_sold,
    ROUND(SUM(oi.price), 2) AS product_revenue,
    ROUND(AVG(oi.price), 2) AS avg_unit_price
FROM gold.fact_order_items oi
JOIN gold.dim_products p ON oi.product_id = p.product_id
GROUP BY p.product_id, p.category_name_en
ORDER BY product_revenue DESC
LIMIT 10;

-- Category Performance (Revenue & Demand)
SELECT
    p.category_name_en,
    COUNT(DISTINCT oi.order_id) AS order_count,
    COUNT(*) AS items_sold,
    ROUND(SUM(oi.price), 2) AS items_revenue,
    ROUND(SUM(oi.freight_value), 2) AS freight_total,
    ROUND(SUM(oi.total_item_value), 2) AS total_value
FROM gold.fact_order_items oi
JOIN gold.dim_products p ON oi.product_id = p.product_id
GROUP BY p.category_name_en
ORDER BY total_value DESC;
