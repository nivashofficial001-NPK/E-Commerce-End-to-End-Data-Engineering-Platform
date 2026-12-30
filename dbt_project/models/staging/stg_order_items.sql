SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date,
    price,
    freight_value,
    total_item_value,
    _batch_id,
    _updated_at
FROM {{ source('silver', 'order_items') }}
