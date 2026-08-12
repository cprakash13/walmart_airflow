SELECT
    DISTINCT
    product_id,
    product_name,
    category,
    brand,
    product_created_timestamp,
    product_updated_timestamp,
    product_is_active,
    product_processed_at
FROM
    {{ ref('obt') }}