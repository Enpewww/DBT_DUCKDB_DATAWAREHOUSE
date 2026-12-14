{% snapshot snap_mismatched_branches %}

{{
    config(
        unique_key='branch_id',
        strategy='check',
        check_cols='all',
        invalidate_hard_deletes=True
    )
}}

SELECT *
FROM {{ ref('stg_mismatched_branches') }}

{% endsnapshot %}
