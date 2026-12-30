-- Dashboard 3: Customer Analytics
-- Customer Distribution by State
SELECT
    c.state,
    COUNT(DISTINCT c.customer_unique_id) AS unique_customers,
    COUNT(f.order_id) AS total_orders,
    ROUND(SUM(f.order_total_value), 2) AS total_spend
FROM gold.dim_customers c
LEFT JOIN gold.fact_orders f ON c.customer_id = f.customer_id
GROUP BY c.state
ORDER BY unique_customers DESC;

-- Repeat vs One-Time Customers (by customer_unique_id)
SELECT
    CASE WHEN total_orders > 1 THEN 'Repeat Customer' ELSE 'One-Time Customer' END AS customer_segment,
    COUNT(DISTINCT customer_unique_id) AS unique_customers
FROM gold.dim_customers
GROUP BY CASE WHEN total_orders > 1 THEN 'Repeat Customer' ELSE 'One-Time Customer' END;

-- Top 10 Cities by Order Count & Revenue
SELECT
    c.city,
    c.state,
    COUNT(f.order_id) AS orders,
    ROUND(SUM(f.order_total_value), 2) AS total_revenue
FROM gold.fact_orders f
JOIN gold.dim_customers c ON f.customer_id = c.customer_id
GROUP BY c.city, c.state
ORDER BY orders DESC
LIMIT 10;
