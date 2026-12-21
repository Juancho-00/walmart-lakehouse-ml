{{ config(
    unique_key='store_id'
) }}

with fuente as (
    select *
    from {{ source('bronze', 'stores') }}
    {% if is_incremental() %}
        where _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
),

limpio as (
    select
        cast(store_id as bigint)                 as store_id,
        nullif(trim(store_name), '')             as store_name,
        nullif(trim(city), '')                   as city,
        nullif(trim(province), '')               as province,
        nullif(trim(country), '')                as country,
        case upper(trim(is_active)) when 'Y' then true when 'N' then false end as is_active,
        cast(created_timestamp as timestamp_ntz) as created_timestamp,
        cast(updated_timestamp as timestamp_ntz) as updated_timestamp,
        _ingested_at,
        _batch_id
    from fuente
    where store_id is not null
),

dedup as (
    select *
    from limpio
    qualify row_number() over (
        partition by store_id
        order by updated_timestamp desc, _ingested_at desc, _batch_id desc
    ) = 1
)

select * from dedup
