WITH tx_audit AS (
    SELECT
        'transactions' AS entity_name,
        (SELECT COUNT(*) FROM {{ source('raw', 'transactions') }}) AS bronze_row_count,
        (SELECT COUNT(*) FROM {{ ref('stg_transactions') }}) AS silver_clean_row_count,
        (SELECT COUNT(*) FROM {{ ref('quarantine_records') }} WHERE source_table = 'raw.transactions') AS quarantine_row_count,
        (SELECT COUNT(*) FROM {{ ref('stg_mismatched_transactions') }}) AS mismatch_snapshot_row_count,
        (SELECT COUNT(*) FROM {{ ref('fct_transactions') }}) AS gold_row_count,
        CAST(0 AS BIGINT) AS gold_unknown_member_count
),

customer_audit AS (
    SELECT
        'customers' AS entity_name,
        (SELECT COUNT(*) FROM {{ source('raw', 'customers') }}) AS bronze_row_count,
        (SELECT COUNT(*) FROM {{ ref('stg_customers') }}) AS silver_clean_row_count,
        (SELECT COUNT(*) FROM {{ ref('quarantine_records') }} WHERE source_table = 'raw.customers') AS quarantine_row_count,
        (SELECT COUNT(*) FROM {{ ref('stg_mismatched_customers') }}) AS mismatch_snapshot_row_count,
        (SELECT COUNT(*) FROM {{ ref('dim_customer') }}) AS gold_row_count,
        (SELECT COUNT(*) FROM {{ ref('dim_customer') }} WHERE is_unknown_member = TRUE) AS gold_unknown_member_count
),

branch_audit AS (
    SELECT
        'branches' AS entity_name,
        (SELECT COUNT(*) FROM {{ source('raw', 'branches') }}) AS bronze_row_count,
        (SELECT COUNT(*) FROM {{ ref('stg_branches') }}) AS silver_clean_row_count,
        (SELECT COUNT(*) FROM {{ ref('quarantine_records') }} WHERE source_table = 'raw.branches') AS quarantine_row_count,
        (SELECT COUNT(*) FROM {{ ref('stg_mismatched_branches') }}) AS mismatch_snapshot_row_count,
        (SELECT COUNT(*) FROM {{ ref('dim_branch') }}) AS gold_row_count,
        (SELECT COUNT(*) FROM {{ ref('dim_branch') }} WHERE is_unknown_member = TRUE) AS gold_unknown_member_count
),

combined AS (
    SELECT * FROM tx_audit
    UNION ALL
    SELECT * FROM customer_audit
    UNION ALL
    SELECT * FROM branch_audit
)

SELECT
    entity_name,
    bronze_row_count,
    silver_clean_row_count,
    quarantine_row_count,
    mismatch_snapshot_row_count,
    gold_row_count,
    gold_unknown_member_count,
    bronze_row_count - (silver_clean_row_count + quarantine_row_count) AS bronze_to_silver_variance,
    silver_clean_row_count - (gold_row_count - gold_unknown_member_count) AS silver_to_gold_variance,
    CASE
        WHEN (bronze_row_count - (silver_clean_row_count + quarantine_row_count)) = 0
         AND (silver_clean_row_count - (gold_row_count - gold_unknown_member_count)) = 0
        THEN 'RECONCILED'
        ELSE 'MISMATCH'
    END AS reconciliation_status,
    CURRENT_TIMESTAMP AS audited_at
FROM combined
