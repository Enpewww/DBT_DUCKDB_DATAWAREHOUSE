{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge'
    )
}}

WITH src_tx AS (
    SELECT *
    FROM {{ ref('stg_transactions') }}
    WHERE {{ incremental_lookback_filter('updated_at') }}
),

customers AS (
    SELECT customer_id, customer_sk
    FROM {{ ref('dim_customer') }}
    WHERE is_unknown_member = FALSE
),

branches AS (
    SELECT branch_id, branch_sk
    FROM {{ ref('dim_branch') }}
    WHERE is_unknown_member = FALSE
),

dates AS (
    SELECT full_date, date_sk
    FROM {{ ref('dim_date') }}
)

SELECT
    t.transaction_id,
    COALESCE(c.customer_sk, CAST(-1 AS BIGINT)) AS customer_sk,
    COALESCE(b.branch_sk, CAST(-1 AS BIGINT)) AS branch_sk,
    d.date_sk,
    t.customer_id,
    t.branch_id,
    t.transaction_date,
    t.transaction_date_day,
    t.updated_at,
    t.update_lag_hours,
    t.amount,
    t.currency,
    t.payment_method,
    t.transaction_status,
    t.channel,
    t.merchant_category,
    t.device_type,
    t.fraud_flag,
    t.is_fraud,
    t.promo_code,
    t.is_broken_customer_fk,
    t.is_broken_branch_fk,
    t.is_late_updated,
    t.is_tx_before_branch_opening,
    t._batch_id,
    t._source_file,
    t._row_num,
    t._ingested_at
FROM src_tx AS t
LEFT JOIN customers AS c
    ON t.customer_id = c.customer_id
LEFT JOIN branches AS b
    ON t.branch_id = b.branch_id
LEFT JOIN dates AS d
    ON t.transaction_date_day = d.full_date
