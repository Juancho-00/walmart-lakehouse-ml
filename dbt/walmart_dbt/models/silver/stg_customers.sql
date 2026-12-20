{{ config(
    unique_key='customer_id',
    post_hook="delete from {{ this }} where is_active = false"
) }}

with fuente as (
    select *
    from {{ source('bronze', 'customers') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
),

limpio as (
    select
        cast(customer_id as bigint)              as customer_id,
        nullif(trim(first_name), '')             as first_name,
        nullif(trim(last_name), '')              as last_name,
        nullif(lower(trim(email)), '')           as email,
        nullif(trim(phone), '')                  as phone,
        nullif(trim(city), '')                   as city,
        nullif(trim(province), '')               as province,
        nullif(trim(country), '')                as country,
        cast(is_active as boolean)               as is_active,
        -- si en Bronze es texto, cambia la línea de arriba por algo como:
        -- case upper(trim(is_active)) when 'Y' then true when 'N' then false end as is_active,
        cast(created_timestamp as timestamp_ntz) as created_timestamp,
        cast(updated_timestamp as timestamp_ntz) as updated_timestamp,
        _ingested_at,
        _batch_id
    from fuente
    where customer_id is not null
),

dedup as (
    select *
    from limpio
    qualify row_number() over (
        partition by customer_id
        order by updated_timestamp desc, _ingested_at desc, _batch_id desc
    ) = 1
)

select * from dedup