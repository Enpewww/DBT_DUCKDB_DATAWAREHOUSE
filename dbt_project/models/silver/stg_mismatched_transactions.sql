WITH ranked_tx AS (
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
        _ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(transaction_id)
            ORDER BY updated_at DESC, _ingested_at DESC, _row_num ASC
        ) AS rn
    FROM {{ source('raw', 'transactions') }}
),

classified AS (
    SELECT
        t.*,
        (c.customer_id IS NULL) AS is_broken_customer_fk,
        (b.branch_id IS NULL) AS is_broken_branch_fk
    FROM ranked_tx AS t
    LEFT JOIN {{ ref('stg_customers') }} AS c
        ON t.customer_id = c.customer_id
    LEFT JOIN {{ ref('stg_branches') }} AS b
        ON t.branch_id = b.branch_id
)

SELECT
    transaction_id || '_' || CAST(_row_num AS VARCHAR) AS mismatch_key,
    CASE
        WHEN rn > 1 THEN 'DUPLICATE'
        WHEN amount IS NULL OR amount <= 0 THEN 'INVALID_AMOUNT'
        ELSE 'BROKEN_FK'
    END AS mismatch_category,
    CASE
        WHEN rn > 1 THEN 'DUPLICATE_TRANSACTION_ID'
        WHEN amount IS NULL THEN 'NULL_AMOUNT'
        WHEN amount <= 0 THEN 'NEGATIVE_AMOUNT'
        WHEN is_broken_customer_fk AND is_broken_branch_fk THEN 'BROKEN_CUSTOMER_AND_BRANCH_FK'
        WHEN is_broken_customer_fk THEN 'BROKEN_CUSTOMER_FK'
        ELSE 'BROKEN_BRANCH_FK'
    END AS mismatch_reason,
    (rn > 1 OR amount IS NULL OR amount <= 0) AS is_quarantined,
    transaction_id,
    customer_id,
    branch_id,
    transaction_date,
    amount,
    payment_method,
    transaction_status,
    channel,
    updated_at,
    merchant_category,
    device_type,
    currency,
    fraud_flag,
    promo_code,
    is_broken_customer_fk,
    is_broken_branch_fk,
    _batch_id,
    _source_file,
    _row_num,
    _ingested_at
FROM classified
WHERE rn > 1
   OR amount IS NULL
   OR amount <= 0
   OR is_broken_customer_fk
   OR is_broken_branch_fk
