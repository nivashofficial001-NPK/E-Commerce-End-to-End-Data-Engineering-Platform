-- Grain: 1 row per (review_id, order_id)
SELECT
    r.review_id,
    r.order_id,
    o.customer_id,
    CASE
        WHEN r.review_creation_date IS NOT NULL
        THEN TO_CHAR(r.review_creation_date::DATE, 'YYYYMMDD')::INTEGER
        ELSE NULL
    END AS review_date_key,
    r.review_score,
    (
        COALESCE(NULLIF(TRIM(r.review_comment_title), ''), NULL) IS NOT NULL
        OR COALESCE(NULLIF(TRIM(r.review_comment_message), ''), NULL) IS NOT NULL
    ) AS has_comment,
    r.review_creation_date,
    r.review_answer_timestamp
FROM {{ ref('stg_reviews') }} r
INNER JOIN {{ ref('stg_orders') }} o
    ON r.order_id = o.order_id
