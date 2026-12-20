{{
    config(
        unique_key='store_id'
    )
}}

with fuente as (
    select
        cast(store_id as bigint) as store_id,
        nullif(trim(store_name), '') as store_name,
        nullif(trim(city), '') as city,
        nullif(trim(province), '') as province,
        nullif(trim(country), '') as country,
        cast(created_timestamp as timestamp_ntz) as created_timestamp,
        cast(updated_timestamp as timestamp_ntz) as updated_timestamp,
        case
            when upper(trim(is_active)) in ('Y', '1', 'T') then true
            when upper(trim(is_active)) in ('N', '0', 'F') then false
            else null
        end as is_active,
        cast(_ingested_at as timestamp) as _ingested_at,
        cast(_source_table as string) as _source_table,
        cast(_batch_id as string) as _batch_id
    from {{ source('bronze', 'stores') }}
    where store_id is not null

    {% if is_incremental() %}
        and _ingested_at > (select max(_ingested_at) from {{ this }})
    {% endif %}
)

select *
from fuente
qualify row_number() over (
    partition by store_id
    order by updated_timestamp desc, _ingested_at desc, _batch_id desc
) = 1
