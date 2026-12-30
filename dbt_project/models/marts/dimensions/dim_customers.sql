WITH order_counts AS (
    SELECT
        c.customer_unique_id,
        COUNT(o.order_id) AS total_orders
    FROM {{ ref('stg_customers') }} c
    LEFT JOIN {{ ref('stg_orders') }} o
        ON c.customer_id = o.customer_id
    GROUP BY c.customer_unique_id
)
SELECT
    c.customer_id,
    c.customer_unique_id,
    c.zip_code_prefix,
    c.city,
    c.state,
    COALESCE(oc.total_orders, 0) AS total_orders,
    COALESCE(oc.total_orders, 0) > 1 AS is_repeat_customer
FROM {{ ref('stg_customers') }} c
LEFT JOIN order_counts oc
    ON c.customer_unique_id = oc.customer_unique_id
