select
    product_id,
    product_name,
    category,
    brand,
    price,
    is_active,
    created_timestamp,
    updated_timestamp
from {{ ref('stg_products') }}
