{% set previos = "partition by category order by fecha rows between" %}

with base as (
    select category, fecha, unidades
    from {{ ref('demanda_diaria') }}

    union all

    -- el siguiente día, todavía sin ventas: es la fila que vamos a predecir
    select category, date_add(max(fecha), 1) as fecha, null as unidades
    from {{ ref('demanda_diaria') }}
    group by category
)

select
    category,
    fecha,
    unidades,
    dayofweek(fecha) as dia_semana,
    lag(unidades, 1) over (partition by category order by fecha) as unidades_hace_1_dia,
    lag(unidades, 7) over (partition by category order by fecha) as unidades_hace_7_dias,
    avg(unidades) over ({{ previos }} 7 preceding and 1 preceding) as promedio_7_dias,
    avg(unidades) over ({{ previos }} 28 preceding and 1 preceding) as promedio_28_dias,
    avg(unidades) over ({{ previos }} unbounded preceding and 1 preceding) as promedio_historico
from base
qualify row_number() over (partition by category order by fecha) > 28