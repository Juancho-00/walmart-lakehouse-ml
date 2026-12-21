{{ config(
    unique_key='employee_id'
) }}

with fuente as (
    select *
    from {{ source('bronze', 'employees') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
),

limpio as (
    select
        cast(employee_id as bigint)              as employee_id,
        cast(store_id as bigint)                 as store_id,
        nullif(trim(first_name), '')             as first_name,
        nullif(trim(last_name), '')              as last_name,
        nullif(lower(trim(email)), '')           as email,
        nullif(trim(job_title), '')              as job_title,
        cast(salary as decimal(10, 2))           as salary,
        case upper(trim(is_active)) when 'Y' then true when 'N' then false end as is_active,
        cast(created_timestamp as timestamp_ntz) as created_timestamp,
        cast(updated_timestamp as timestamp_ntz) as updated_timestamp,
        _ingested_at,
        _batch_id
    from fuente
    where employee_id is not null
),

dedup as (
    select *
    from limpio
    qualify row_number() over (
        partition by employee_id
        order by updated_timestamp desc, _ingested_at desc, _batch_id desc
    ) = 1
)

select * from dedup
