{{ config(
    unique_key='product_id'
) }}

with fuente as (
    select *
    from {{ source('bronze', 'products') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
),

limpio as (
    select
        cast(product_id as bigint)               as product_id,
        nullif(trim(product_name), '')           as product_name,
        nullif(trim(category), '')               as category,
        nullif(trim(brand), '')                  as brand,
        cast(price as decimal(10, 2))            as price,
        case upper(trim(is_active)) when 'Y' then true when 'N' then false end as is_active,
        cast(created_timestamp as timestamp_ntz) as created_timestamp,
        cast(updated_timestamp as timestamp_ntz) as updated_timestamp,
        _ingested_at,
        _batch_id
    from fuente
    where product_id is not null
),

dedup as (
    select *
    from limpio
    qualify row_number() over (
        partition by product_id
        order by updated_timestamp desc, _ingested_at desc, _batch_id desc
    ) = 1
)

select * from dedup
