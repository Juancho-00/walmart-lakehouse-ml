with ventas as (
    select
        p.category,
        f.order_date as fecha,
        f.quantity
    from {{ ref('fact_sales') }} as f
    inner join {{ ref('dim_products') }} as p
        on f.product_key = p.dbt_scd_id
    -- hora Colombia
    where f.order_date < to_date(from_utc_timestamp(current_timestamp(), 'America/Bogota'))
),

calendario as (
    select explode(sequence(min(fecha), max(fecha), interval 1 day)) as fecha
    from ventas
),

categorias as (
    select distinct category from ventas
),

ventas_por_dia as (
    select category, fecha, sum(quantity) as unidades
    from ventas
    group by category, fecha
)

select
    c.category,
    d.fecha,
    coalesce(v.unidades, 0) as unidades
from categorias as c
cross join calendario as d
left join ventas_por_dia as v
    on  c.category = v.category
    and d.fecha = v.fecha