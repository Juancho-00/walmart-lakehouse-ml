{{ config(materialized='table') }}

with order_items as (select * from {{ ref('stg_order_items') }}),
orders      as (select * from {{ ref('stg_orders') }}),
products    as (select * from {{ ref('stg_products') }}),
customers   as (select * from {{ ref('stg_customers') }}),
stores      as (select * from {{ ref('stg_stores') }})

select
    -- llaves PK
    oi.order_item_id,
    oi.order_id,
    oi.product_id,
    o.customer_id,
    o.store_id,

    -- línea de pedido (métricas)
    oi.quantity,
    oi.unit_price,
    oi.line_amount,

    -- pedido (sin total_amount)
    o.order_timestamp,
    cast(o.order_timestamp as date) as order_date,
    o.payment_method,
    o.order_status,

    -- producto
    p.product_name,
    p.category    as product_category,
    p.brand       as product_brand,
    p.price       as product_list_price,

    -- cliente
    c.first_name  as customer_first_name,
    c.last_name   as customer_last_name,
    c.city        as customer_city,
    c.province    as customer_province,
    c.country     as customer_country,

    -- tienda
    s.store_name,
    s.city        as store_city,
    s.province    as store_province,
    s.country     as store_country,

    -- flags de estado (para filtrar en Gold)
    oi.is_active  as order_item_is_active,
    o.is_active   as order_is_active,
    p.is_active   as product_is_active,
    c.is_active   as customer_is_active,
    s.is_active   as store_is_active,

    -- auditoría
    current_timestamp() as _obt_loaded_at

from order_items oi
left join orders    o on oi.order_id    = o.order_id
left join products  p on oi.product_id  = p.product_id
left join customers c on o.customer_id  = c.customer_id
left join stores    s on o.store_id     = s.store_id