{{ config(
    unique_key='order_item_id'
) }}

with fuente as (
    select *
    from {{ source('bronze', 'order_items') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
),

limpio as (
    select
        cast(order_item_id as bigint)            as order_item_id,
        cast(order_id as bigint)                 as order_id,
        cast(product_id as bigint)               as product_id,
        cast(quantity as int)                    as quantity,
        cast(unit_price as decimal(10, 2))       as unit_price,
        cast(line_amount as decimal(12, 2))      as line_amount,
        case upper(trim(is_active)) when 'Y' then true when 'N' then false end as is_active,
        cast(created_timestamp as timestamp_ntz) as created_timestamp,
        cast(updated_timestamp as timestamp_ntz) as updated_timestamp,
        _ingested_at,
        _batch_id
    from fuente
    where order_item_id is not null
),

-- grano = order_item_id: (order_id, product_id) se repite en Bronze, no sirve como llave
dedup as (
    select *
    from limpio
    qualify row_number() over (
        partition by order_item_id
        order by updated_timestamp desc, _ingested_at desc, _batch_id desc
    ) = 1
)

select * from dedup
