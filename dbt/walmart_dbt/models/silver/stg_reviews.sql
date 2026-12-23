{{ config(
    unique_key='review_id',
    matched_condition='DBT_INTERNAL_SOURCE.updated_timestamp >= DBT_INTERNAL_DEST.updated_timestamp'
) }}

with fuente as (
    select *
    from {{ source('bronze', 'reviews') }}
    {% if is_incremental() %}
    where _ingested_at > (select coalesce(max(_ingested_at), timestamp '1900-01-01') from {{ this }})
    {% endif %}
),

limpio as (
    select
        try_cast(trim(review_id) as bigint) as review_id,
        try_cast(trim(order_item_id) as bigint) as order_item_id,
        try_cast(trim(rating) as int) as rating,
        nullif(trim(review_text), '') as review_text,
        try_cast(trim(review_timestamp) as timestamp_ntz) as review_timestamp,
        try_cast(trim(updated_timestamp) as timestamp_ntz) as updated_timestamp,
        _source_file,
        _ingested_at,
        _batch_id
    from fuente
),

filtrado as (
    select *
    from limpio
    where review_id is not null
),

dedup as (
    select
        *,
        row_number() over (
            partition by review_id
            order by updated_timestamp desc nulls last, _ingested_at desc
        ) as rn
    from filtrado
)

select
    review_id,
    order_item_id,
    rating,
    review_text,
    review_timestamp,
    updated_timestamp,
    _source_file,
    _ingested_at,
    _batch_id
from dedup
where rn = 1
