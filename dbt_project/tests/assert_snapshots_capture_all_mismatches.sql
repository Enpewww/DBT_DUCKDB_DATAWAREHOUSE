-- Fails if any quarantined/broken-FK transaction, duplicate customer, or
-- inconsistent branch is missing from its corresponding active SCD Type 2 snapshot.

WITH missing_tx AS (
    SELECT
        'snap_mismatched_transactions' AS snapshot_name,
        src.mismatch_key AS missing_key,
        src.mismatch_reason
    FROM {{ ref('stg_mismatched_transactions') }} AS src
    LEFT JOIN {{ ref('snap_mismatched_transactions') }} AS snap
        ON src.mismatch_key = snap.mismatch_key
       AND snap.dbt_valid_to IS NULL
    WHERE snap.mismatch_key IS NULL
),

missing_customers AS (
    SELECT
        'snap_mismatched_customers' AS snapshot_name,
        src.mismatch_key AS missing_key,
        src.mismatch_reason
    FROM {{ ref('stg_mismatched_customers') }} AS src
    LEFT JOIN {{ ref('snap_mismatched_customers') }} AS snap
        ON src.mismatch_key = snap.mismatch_key
       AND snap.dbt_valid_to IS NULL
    WHERE snap.mismatch_key IS NULL
),

missing_branches AS (
    SELECT
        'snap_mismatched_branches' AS snapshot_name,
        src.branch_id AS missing_key,
        src.mismatch_reason
    FROM {{ ref('stg_mismatched_branches') }} AS src
    LEFT JOIN {{ ref('snap_mismatched_branches') }} AS snap
        ON src.branch_id = snap.branch_id
       AND snap.dbt_valid_to IS NULL
    WHERE snap.branch_id IS NULL
),

missing_quarantined_tx AS (
    SELECT
        'snap_mismatched_transactions_vs_quarantine' AS snapshot_name,
        q.record_pk || '_' || CAST(q._row_num AS VARCHAR) AS missing_key,
        q.quarantine_reason AS mismatch_reason
    FROM {{ ref('quarantine_records') }} AS q
    LEFT JOIN {{ ref('snap_mismatched_transactions') }} AS snap
        ON (q.record_pk || '_' || CAST(q._row_num AS VARCHAR)) = snap.mismatch_key
       AND snap.dbt_valid_to IS NULL
    WHERE q.source_table = 'raw.transactions'
      AND snap.mismatch_key IS NULL
),

missing_quarantined_customers AS (
    SELECT
        'snap_mismatched_customers_vs_quarantine' AS snapshot_name,
        q.record_pk || '_' || CAST(q._row_num AS VARCHAR) AS missing_key,
        q.quarantine_reason AS mismatch_reason
    FROM {{ ref('quarantine_records') }} AS q
    LEFT JOIN {{ ref('snap_mismatched_customers') }} AS snap
        ON (q.record_pk || '_' || CAST(q._row_num AS VARCHAR)) = snap.mismatch_key
       AND snap.dbt_valid_to IS NULL
    WHERE q.source_table = 'raw.customers'
      AND snap.mismatch_key IS NULL
)

SELECT * FROM missing_tx
UNION ALL
SELECT * FROM missing_customers
UNION ALL
SELECT * FROM missing_branches
UNION ALL
SELECT * FROM missing_quarantined_tx
UNION ALL
SELECT * FROM missing_quarantined_customers
