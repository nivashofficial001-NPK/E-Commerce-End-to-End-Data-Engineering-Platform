-- Dashboard 1: Executive Sales Overview
-- KPI Summary (Total Orders, Delivered Revenue, Average Order Value)
SELECT
    COUNT(*) AS total_orders,
    SUM(CASE WHEN order_status = 'delivered' THEN 1 ELSE 0 END) AS delivered_orders,
    ROUND(SUM(order_total_value), 2) AS total_gmv,
    ROUND(SUM(items_revenue), 2) AS items_revenue,
    ROUND(AVG(CASE WHEN order_total_value > 0 THEN order_total_value END), 2) AS avg_order_value
FROM gold.fact_orders;

-- Monthly Revenue Trend
SELECT
    d.year_month,
    COUNT(f.order_id) AS orders,
    ROUND(SUM(f.order_total_value), 2) AS total_revenue,
    ROUND(AVG(f.order_total_value), 2) AS avg_order_value
FROM gold.fact_orders f
JOIN gold.dim_date d ON f.purchase_date_key = d.date_key
GROUP BY d.year_month
ORDER BY d.year_month;

-- Daily Order Volume
SELECT
    d.full_date,
    COUNT(f.order_id) AS daily_orders,
    ROUND(SUM(f.order_total_value), 2) AS daily_revenue
FROM gold.fact_orders f
JOIN gold.dim_date d ON f.purchase_date_key = d.date_key
GROUP BY d.full_date
ORDER BY d.full_date;
