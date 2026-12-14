WITH clean_branches AS (
    SELECT
        {{ safe_surrogate_key(['branch_id']) }} AS branch_sk,
        branch_id,
        branch_name,
        region,
        branch_status,
        is_active,
        branch_type,
        opening_date,
        first_tx_date,
        manager_name,
        city,
        has_name_city_mismatch,
        has_tx_before_opening,
        FALSE AS is_unknown_member,
        _batch_id,
        _ingested_at
    FROM {{ ref('stg_branches') }}
),

unknown_member AS (
    SELECT
        CAST(-1 AS BIGINT) AS branch_sk,
        'UNKNOWN' AS branch_id,
        'Unknown Branch' AS branch_name,
        'UNKNOWN' AS region,
        'UNKNOWN' AS branch_status,
        FALSE AS is_active,
        'UNKNOWN' AS branch_type,
        CAST(NULL AS DATE) AS opening_date,
        CAST(NULL AS DATE) AS first_tx_date,
        'UNKNOWN' AS manager_name,
        'UNKNOWN' AS city,
        FALSE AS has_name_city_mismatch,
        FALSE AS has_tx_before_opening,
        TRUE AS is_unknown_member,
        CAST(NULL AS VARCHAR) AS _batch_id,
        CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS _ingested_at
)

SELECT * FROM clean_branches
UNION ALL
SELECT * FROM unknown_member
