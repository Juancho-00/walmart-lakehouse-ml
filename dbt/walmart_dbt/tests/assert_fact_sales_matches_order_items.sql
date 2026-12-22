with stg as (
    select
        count(*) as row_count,
        coalesce(sum(line_amount), 0) as sum_line_amount
    from {{ ref('stg_order_items') }}
),
fact as (
    select
        count(*) as row_count,
        coalesce(sum(line_amount), 0) as sum_line_amount
    from {{ ref('fact_sales') }}
)

select
    stg.row_count as stg_rows,
    fact.row_count as fact_rows,
    stg.sum_line_amount as stg_sum_line_amount,
    fact.sum_line_amount as fact_sum_line_amount
from stg
cross join fact
where stg.row_count != fact.row_count
   or stg.sum_line_amount != fact.sum_line_amount
