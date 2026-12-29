-- Recalcula dos features uniendo por fecha, sin funciones de ventana.
-- Si alguna mirara el día que se predice, los valores no coincidirían.
with recalculo as (
    select
        f.category,
        f.fecha,
        f.unidades_hace_1_dia,
        f.promedio_7_dias,
        max(case when d.fecha = date_sub(f.fecha, 1) then d.unidades end) as esperado_1_dia,
        avg(d.unidades) as esperado_7_dias
    from {{ ref('features_demanda') }} as f
    left join {{ ref('demanda_diaria') }} as d
        on  f.category = d.category
        and d.fecha between date_sub(f.fecha, 7) and date_sub(f.fecha, 1)
    group by f.category, f.fecha, f.unidades_hace_1_dia, f.promedio_7_dias
)

select *
from recalculo
where not (unidades_hace_1_dia <=> esperado_1_dia)
   or abs(promedio_7_dias - esperado_7_dias) > 0.001