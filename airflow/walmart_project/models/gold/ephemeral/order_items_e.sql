SELECT
    DISTINCT
    order_item_id,
    order_item_created_timestamp,
    order_item_updated_timestamp,
    order_item_is_active,
    order_item_processed_at
FROM
    {{ ref('obt') }}