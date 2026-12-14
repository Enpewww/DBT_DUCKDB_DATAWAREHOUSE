{% macro safe_surrogate_key(field_list) -%}
    {%- set fields = field_list if field_list is iterable and field_list is not string else [field_list] -%}
    {%- set normalized = [] -%}
    {%- for field in fields -%}
        {%- do normalized.append("COALESCE(CAST(" ~ field ~ " AS VARCHAR), '__NULL__')") -%}
    {%- endfor -%}
    GREATEST(
        CAST(
            (hash(CONCAT_WS('|', {{ normalized | join(', ') }})) & CAST(9223372036854775807 AS UBIGINT))
            AS BIGINT
        ),
        1
    )
{%- endmacro %}
