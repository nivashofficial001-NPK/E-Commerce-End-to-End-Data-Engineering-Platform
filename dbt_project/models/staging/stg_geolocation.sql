SELECT
    zip_code_prefix,
    city,
    state,
    avg_latitude AS latitude,
    avg_longitude AS longitude,
    sample_count,
    _batch_id,
    _updated_at
FROM {{ source('silver', 'geolocation') }}
