WITH ranked_tx AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(transaction_id)
            ORDER BY updated_at DESC, _ingested_at DESC, _row_num ASC
        ) AS rn
    FROM {{ source('raw', 'transactions') }}
),

tx_quarantine AS (
    SELECT
        'raw.transactions__' || TRIM(transaction_id) || '__' || CAST(_row_num AS VARCHAR) AS quarantine_id,
        'raw.transactions' AS source_table,
        TRIM(transaction_id) AS record_pk,
        CASE
            WHEN rn > 1 THEN 'DUPLICATE_TRANSACTION_ID'
            WHEN amount IS NULL THEN 'NULL_AMOUNT'
            WHEN amount <= 0 THEN 'NEGATIVE_AMOUNT'
        END AS quarantine_reason,
        CAST(
            TO_JSON(
                STRUCT_PACK(
                    transaction_id := transaction_id,
                    customer_id := customer_id,
                    branch_id := branch_id,
                    transaction_date := CAST(transaction_date AS VARCHAR),
                    amount := amount,
                    payment_method := payment_method,
                    transaction_status := transaction_status,
                    channel := channel,
                    updated_at := CAST(updated_at AS VARCHAR),
                    merchant_category := merchant_category,
                    device_type := device_type,
                    currency := currency,
                    fraud_flag := fraud_flag,
                    promo_code := promo_code
                )
            ) AS VARCHAR
        ) AS raw_payload_json,
        _batch_id,
        _source_file,
        _row_num,
        _ingested_at
    FROM ranked_tx
    WHERE rn > 1
       OR amount IS NULL
       OR amount <= 0
),

ranked_customers AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(customer_id)
            ORDER BY
                CASE UPPER(TRIM(kyc_status))
                    WHEN 'VERIFIED' THEN 1
                    WHEN 'PENDING' THEN 2
                    WHEN 'REJECTED' THEN 3
                    ELSE 4
                END,
                CASE UPPER(TRIM(customer_status))
                    WHEN 'ACTIVE' THEN 1
                    ELSE 2
                END,
                registration_date DESC,
                _row_num ASC
        ) AS rn
    FROM {{ source('raw', 'customers') }}
),

customer_quarantine AS (
    SELECT
        'raw.customers__' || TRIM(customer_id) || '__' || CAST(_row_num AS VARCHAR) AS quarantine_id,
        'raw.customers' AS source_table,
        TRIM(customer_id) AS record_pk,
        'DUPLICATE_CUSTOMER_ID' AS quarantine_reason,
        CAST(
            TO_JSON(
                STRUCT_PACK(
                    customer_id := customer_id,
                    customer_name := customer_name,
                    city := city,
                    registration_date := CAST(registration_date AS VARCHAR),
                    customer_status := customer_status,
                    customer_segment := customer_segment,
                    email := email,
                    phone_number := phone_number,
                    birth_date := CAST(birth_date AS VARCHAR),
                    occupation := occupation,
                    income_band := income_band,
                    kyc_status := kyc_status
                )
            ) AS VARCHAR
        ) AS raw_payload_json,
        _batch_id,
        _source_file,
        _row_num,
        _ingested_at
    FROM ranked_customers
    WHERE rn > 1
),

ranked_branches AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(branch_id)
            ORDER BY _ingested_at DESC, _row_num ASC
        ) AS rn
    FROM {{ source('raw', 'branches') }}
),

branch_quarantine AS (
    SELECT
        'raw.branches__' || COALESCE(TRIM(branch_id), 'NULL') || '__' || CAST(_row_num AS VARCHAR) AS quarantine_id,
        'raw.branches' AS source_table,
        COALESCE(TRIM(branch_id), 'NULL') AS record_pk,
        'DUPLICATE_OR_INVALID_BRANCH_ID' AS quarantine_reason,
        CAST(
            TO_JSON(
                STRUCT_PACK(
                    branch_id := branch_id,
                    branch_name := branch_name,
                    region := region,
                    branch_status := branch_status,
                    branch_type := branch_type,
                    opening_date := CAST(opening_date AS VARCHAR),
                    manager_name := manager_name,
                    city := city
                )
            ) AS VARCHAR
        ) AS raw_payload_json,
        _batch_id,
        _source_file,
        _row_num,
        _ingested_at
    FROM ranked_branches
    WHERE rn > 1
       OR branch_id IS NULL
)

SELECT * FROM tx_quarantine
UNION ALL
SELECT * FROM customer_quarantine
UNION ALL
SELECT * FROM branch_quarantine
