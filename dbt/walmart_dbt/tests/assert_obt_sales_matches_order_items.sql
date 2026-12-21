with stg as (
    select
        count(*) as row_count,
        coalesce(sum(line_amount), 0) as sum_line_amount
    from {{ ref('stg_order_items') }}
),
obt as (
    select
        count(*) as row_count,
        coalesce(sum(line_amount), 0) as sum_line_amount
    from {{ ref('obt_sales') }}
)

select
    stg.row_count as stg_rows,
    obt.row_count as obt_rows,
    stg.sum_line_amount as stg_sum_line_amount,
    obt.sum_line_amount as obt_sum_line_amount
from stg
cross join obt
where stg.row_count != obt.row_count
   or stg.sum_line_amount != obt.sum_line_amount