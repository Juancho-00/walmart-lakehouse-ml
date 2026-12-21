{{ config(
    unique_key='order_id'
) }}

with fuente as (
    select *
    from {{ source('bronze', 'orders') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
),

limpio as (
    select
        cast(order_id as bigint)                 as order_id,
        cast(customer_id as bigint)              as customer_id,
        cast(store_id as bigint)                 as store_id,
        cast(order_timestamp as timestamp_ntz)   as order_timestamp,
        nullif(trim(payment_method), '')         as payment_method,
        nullif(trim(order_status), '')           as order_status,
        cast(total_amount as decimal(12, 2))     as total_amount,
        case upper(trim(is_active)) when 'Y' then true when 'N' then false end as is_active,
        cast(created_timestamp as timestamp_ntz) as created_timestamp,
        cast(updated_timestamp as timestamp_ntz) as updated_timestamp,
        _ingested_at,
        _batch_id
    from fuente
    where order_id is not null
),

dedup as (
    select *
    from limpio
    qualify row_number() over (
        partition by order_id
        order by updated_timestamp desc, _ingested_at desc, _batch_id desc
    ) = 1
)

select * from dedup
