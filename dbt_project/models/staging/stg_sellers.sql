SELECT
    seller_id,
    seller_zip_code_prefix AS zip_code_prefix,
    seller_city AS city,
    seller_state AS state,
    _batch_id,
    _updated_at
FROM {{ source('silver', 'sellers') }}
