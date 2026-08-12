SELECT
    DISTINCT
    order_id,
    order_timestamp,
    payment_method,
    order_status,
    order_created_timestamp,
    order_updated_timestamp,
    order_is_active,
    order_processed_at
FROM
    {{ ref('obt') }}