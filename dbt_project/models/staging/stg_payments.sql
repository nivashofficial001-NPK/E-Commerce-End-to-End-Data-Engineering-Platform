SELECT
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value,
    _batch_id,
    _updated_at
FROM {{ source('silver', 'payments') }}
