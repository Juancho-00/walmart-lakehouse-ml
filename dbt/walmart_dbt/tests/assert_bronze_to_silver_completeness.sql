{% set tablas = [
    {"bronze": "customers",   "silver": "stg_customers",   "pk": "customer_id"},
    {"bronze": "stores",      "silver": "stg_stores",      "pk": "store_id"},
    {"bronze": "products",    "silver": "stg_products",    "pk": "product_id"},
    {"bronze": "employees",   "silver": "stg_employees",   "pk": "employee_id"},
    {"bronze": "orders",      "silver": "stg_orders",      "pk": "order_id"},
    {"bronze": "order_items", "silver": "stg_order_items", "pk": "order_item_id"},
    {"bronze": "reviews",     "silver": "stg_reviews",     "pk": "review_id"}
] %}

with comparacion as (
{% for t in tablas %}
    select
        '{{ t.bronze }}' as tabla,
        (select count(distinct {{ t.pk }}) from {{ source('bronze', t.bronze) }}) as bronze_distinct_pks,
        (select count(distinct {{ t.pk }}) from {{ ref(t.silver) }}) as silver_distinct_pks
    {% if not loop.last %}union all{% endif %}
{% endfor %}
)

select *
from comparacion
where bronze_distinct_pks != silver_distinct_pks