select
    customer_id,
    first_name,
    last_name,
    email,
    phone,
    city,
    province,
    country,
    is_active,
    created_timestamp,
    updated_timestamp
from {{ ref('stg_customers') }}