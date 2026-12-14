WITH deduped_valid_tx AS (
    SELECT
        TRIM(branch_id) AS branch_id,
        CAST(transaction_date AS DATE) AS transaction_date_day,
        amount
    FROM {{ source('raw', 'transactions') }}
    {{ deduplicate_by_key(
        'TRIM(transaction_id)',
        ['updated_at DESC', '_ingested_at DESC', '_row_num ASC']
    ) }}
),

first_tx_per_branch AS (
    SELECT
        branch_id,
        MIN(transaction_date_day) AS first_tx_date
    FROM deduped_valid_tx
    WHERE amount IS NOT NULL
      AND amount > 0
    GROUP BY branch_id
),

deduped_branches AS (
    SELECT
        TRIM(branch_id) AS branch_id,
        TRIM(branch_name) AS branch_name,
        TRIM(region) AS region,
        UPPER(TRIM(branch_status)) AS branch_status,
        TRIM(branch_type) AS branch_type,
        opening_date,
        TRIM(manager_name) AS manager_name,
        TRIM(city) AS city,
        _batch_id,
        _source_file,
        _row_num,
        _ingested_at
    FROM {{ source('raw', 'branches') }}
    {{ deduplicate_by_key(
        'TRIM(branch_id)',
        ['_ingested_at DESC', '_row_num ASC']
    ) }}
)

SELECT
    b.branch_id,
    b.branch_name,
    b.region,
    b.branch_status,
    (b.branch_status = 'ACTIVE') AS is_active,
    b.branch_type,
    b.opening_date,
    b.manager_name,
    b.city,
    f.first_tx_date,
    (NOT CONTAINS(LOWER(b.branch_name), LOWER(b.city))) AS has_name_city_mismatch,
    (f.first_tx_date IS NOT NULL AND b.opening_date > f.first_tx_date) AS has_tx_before_opening,
    b._batch_id,
    b._source_file,
    b._row_num,
    b._ingested_at
FROM deduped_branches AS b
LEFT JOIN first_tx_per_branch AS f
    ON b.branch_id = f.branch_id
