SELECT
    product_id,
    category_name_pt,
    category_name_en,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm,
    CASE
        WHEN product_length_cm IS NOT NULL
         AND product_height_cm IS NOT NULL
         AND product_width_cm IS NOT NULL
        THEN ROUND((product_length_cm * product_height_cm * product_width_cm)::NUMERIC, 2)
        ELSE NULL
    END AS product_volume_cm3,
    product_photos_qty
FROM {{ ref('stg_products') }}
