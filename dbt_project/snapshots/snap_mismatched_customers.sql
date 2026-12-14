{% snapshot snap_mismatched_customers %}

{{
    config(
        unique_key='mismatch_key',
        strategy='check',
        check_cols='all',
        invalidate_hard_deletes=True
    )
}}

SELECT *
FROM {{ ref('stg_mismatched_customers') }}

{% endsnapshot %}
