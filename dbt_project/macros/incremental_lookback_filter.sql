{% macro incremental_lookback_filter(timestamp_col, lookback_days=none) -%}
    {%- set days = (lookback_days if lookback_days is not none else var('lookback_days', 3)) | int -%}
    {%- if is_incremental() -%}
        {{ timestamp_col }} >= (
            SELECT COALESCE(MAX({{ timestamp_col }}), TIMESTAMP '1900-01-01') - INTERVAL '{{ days }} days'
            FROM {{ this }}
        )
    {%- else -%}
        1 = 1
    {%- endif -%}
{%- endmacro %}
