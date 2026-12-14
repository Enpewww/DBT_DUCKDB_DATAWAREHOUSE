SELECT
    branch_id,
    CASE
        WHEN has_name_city_mismatch AND has_tx_before_opening THEN 'NAME_CITY_AND_OPENING_DATE'
        WHEN has_name_city_mismatch THEN 'NAME_CITY_MISMATCH'
        ELSE 'TX_BEFORE_OPENING_DATE'
    END AS mismatch_category,
    CASE
        WHEN has_name_city_mismatch AND has_tx_before_opening THEN 'BRANCH_NAME_CITY_MISMATCH_AND_OPENING_DATE_AFTER_FIRST_TX'
        WHEN has_name_city_mismatch THEN 'BRANCH_NAME_DOES_NOT_MATCH_CITY'
        ELSE 'BRANCH_OPENING_DATE_AFTER_FIRST_TX'
    END AS mismatch_reason,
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
    _batch_id,
    _source_file,
    _row_num,
    _ingested_at
FROM {{ ref('stg_branches') }}
WHERE has_name_city_mismatch
   OR has_tx_before_opening
