{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge'
    )
}}

WITH deduped_tx AS (
    SELECT
        TRIM(transaction_id) AS transaction_id,
        TRIM(customer_id) AS customer_id,
        TRIM(branch_id) AS branch_id,
        transaction_date,
        amount,
        TRIM(payment_method) AS payment_method,
        UPPER(TRIM(transaction_status)) AS transaction_status,
        UPPER(TRIM(channel)) AS channel,
        updated_at,
        UPPER(TRIM(merchant_category)) AS merchant_category,
        UPPER(TRIM(device_type)) AS device_type,
        UPPER(TRIM(currency)) AS currency,
        UPPER(TRIM(fraud_flag)) AS fraud_flag,
        NULLIF(TRIM(promo_code), '') AS promo_code,
        _batch_id,
        _source_file,
        _row_num,
        _ingested_at
    FROM {{ source('raw', 'transactions') }}
    {{ deduplicate_by_key(
        'TRIM(transaction_id)',
        ['updated_at DESC', '_ingested_at DESC', '_row_num ASC']
    ) }}
),

valid_tx AS (
    SELECT *
    FROM deduped_tx
    WHERE amount IS NOT NULL
      AND amount > 0
      AND {{ incremental_lookback_filter('updated_at') }}
)

SELECT
    t.transaction_id,
    t.customer_id,
    t.branch_id,
    t.transaction_date,
    CAST(t.transaction_date AS DATE) AS transaction_date_day,
    t.amount,
    t.currency,
    t.payment_method,
    t.transaction_status,
    t.channel,
    t.updated_at,
    ROUND(EPOCH(t.updated_at - t.transaction_date) / 3600.0, 2) AS update_lag_hours,
    (EPOCH(t.updated_at - t.transaction_date) / 3600.0 > 24.0) AS is_late_updated,
    t.merchant_category,
    t.device_type,
    t.fraud_flag,
    (t.fraud_flag = 'Y') AS is_fraud,
    t.promo_code,
    (c.customer_id IS NULL) AS is_broken_customer_fk,
    (b.branch_id IS NULL) AS is_broken_branch_fk,
    (b.opening_date IS NOT NULL AND CAST(t.transaction_date AS DATE) < b.opening_date) AS is_tx_before_branch_opening,
    t._batch_id,
    t._source_file,
    t._row_num,
    t._ingested_at
FROM valid_tx AS t
LEFT JOIN {{ ref('stg_customers') }} AS c
    ON t.customer_id = c.customer_id
LEFT JOIN {{ ref('stg_branches') }} AS b
    ON t.branch_id = b.branch_id
