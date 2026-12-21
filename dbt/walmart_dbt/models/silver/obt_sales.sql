{{ config(materialized='table') }}

{# 1) METADATOS: qué tabla, con qué alias, cómo se une y qué columnas aporta #}
{% set tablas = [
    {"model": "stg_order_items", "alias": "oi",
     "columns": ["oi.order_item_id", "oi.order_id", "oi.product_id",
                 "oi.quantity", "oi.unit_price", "oi.line_amount",
                 "oi.is_active as order_item_is_active"]},

    {"model": "stg_orders", "alias": "o", "join_on": "oi.order_id = o.order_id",
     "columns": ["o.customer_id", "o.store_id", "o.order_timestamp",
                 "cast(o.order_timestamp as date) as order_date",
                 "o.payment_method", "o.order_status",
                 "o.is_active as order_is_active"]},

    {"model": "stg_products", "alias": "p", "join_on": "oi.product_id = p.product_id",
     "columns": ["p.product_name", "p.category as product_category",
                 "p.brand as product_brand", "p.price as product_list_price",
                 "p.is_active as product_is_active"]},

    {"model": "stg_customers", "alias": "c", "join_on": "o.customer_id = c.customer_id",
     "columns": ["c.first_name as customer_first_name", "c.last_name as customer_last_name",
                 "c.city as customer_city", "c.province as customer_province",
                 "c.country as customer_country", "c.is_active as customer_is_active"]},

    {"model": "stg_stores", "alias": "s", "join_on": "o.store_id = s.store_id",
     "columns": ["s.store_name", "s.city as store_city", "s.province as store_province",
                 "s.country as store_country", "s.is_active as store_is_active"]}
] %}

{# 2) Recorre cada tabla y cada una de sus columnas #}
select
{% for t in tablas %}
    {% for col in t.columns %}
    {{ col }},
    {% endfor %}
{% endfor %}
    current_timestamp() as _obt_loaded_at

{# 3) Unión: la primera tabla es la base, las demás son left join #}
from
{% for t in tablas %}
    {% if loop.first %}
    {{ ref(t.model) }} as {{ t.alias }}
    {% else %}
    left join {{ ref(t.model) }} as {{ t.alias }} on {{ t.join_on }}
    {% endif %}
{% endfor %}