with ventas as (
    select * from {{ ref('obt_sales') }}
),

clientes as (
    {{ versiones_dimension('dim_customers', 'customer_id') }}
),

productos as (
    {{ versiones_dimension('dim_products', 'product_id') }}
),

tiendas as (
    {{ versiones_dimension('dim_stores', 'store_id') }}
)

select
    v.order_item_id,
    v.order_id,
    c.dbt_scd_id as customer_key,
    p.dbt_scd_id as product_key,
    s.dbt_scd_id as store_key,
    v.order_timestamp,
    v.order_date,
    v.payment_method,
    v.order_status,
    v.order_is_active,
    v.order_item_is_active,
    v.quantity,
    v.unit_price,
    v.line_amount
from ventas as v
left join clientes as c
    on  v.customer_id = c.customer_id
    and v.order_timestamp >= c.valid_from
    and v.order_timestamp <  c.valid_to
left join productos as p
    on  v.product_id = p.product_id
    and v.order_timestamp >= p.valid_from
    and v.order_timestamp <  p.valid_to
left join tiendas as s
    on  v.store_id = s.store_id
    and v.order_timestamp >= s.valid_from
    and v.order_timestamp <  s.valid_to
