SELECT
    zip_code_prefix,
    city,
    state,
    latitude,
    longitude,
    sample_count
FROM {{ ref('stg_geolocation') }}
