{% set dimensiones = [
    {"modelo": "dim_customers", "llave": "customer_id"},
    {"modelo": "dim_products",  "llave": "product_id"},
    {"modelo": "dim_stores",    "llave": "store_id"},
    {"modelo": "dim_employees", "llave": "employee_id"}
] %}

{% for d in dimensiones %}
select
    '{{ d.modelo }}' as dimension,
    llave,
    dbt_valid_to,
    siguiente_inicio
from (
    select
        {{ d.llave }} as llave,
        dbt_valid_to,
        lead(dbt_valid_from) over (
            partition by {{ d.llave }} order by dbt_valid_from
        ) as siguiente_inicio
    from {{ ref(d.modelo) }}
) as versiones
where siguiente_inicio is not null
  and dbt_valid_to != siguiente_inicio
{% if not loop.last %}union all{% endif %}
{% endfor %}