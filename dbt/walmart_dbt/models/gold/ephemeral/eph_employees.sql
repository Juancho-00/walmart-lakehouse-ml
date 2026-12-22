select
    employee_id,
    store_id,
    first_name,
    last_name,
    email,
    job_title,
    is_active,
    created_timestamp,
    updated_timestamp
from {{ ref('stg_employees') }}
