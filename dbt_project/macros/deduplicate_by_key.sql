{% macro deduplicate_by_key(partition_by, order_by) -%}
    {%- set partition_expr = partition_by | join(', ') if partition_by is iterable and partition_by is not string else partition_by -%}
    {%- set order_expr = order_by | join(', ') if order_by is iterable and order_by is not string else order_by -%}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY {{ partition_expr }}
        ORDER BY {{ order_expr }}
    ) = 1
{%- endmacro %}
