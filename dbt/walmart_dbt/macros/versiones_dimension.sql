{% macro versiones_dimension(dimension, llave) %}
    select
        {{ llave }},
        dbt_scd_id,
        case
            when row_number() over (partition by {{ llave }} order by dbt_valid_from) = 1
                then cast('1900-01-01' as timestamp_ntz)
            else dbt_valid_from
        end as valid_from,
        dbt_valid_to as valid_to
    from {{ ref(dimension) }}
{% endmacro %}
