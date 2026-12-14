WITH ranked_customers AS (
    SELECT
        TRIM(customer_id) AS customer_id,
        TRIM(customer_name) AS customer_name,
        TRIM(city) AS city,
        registration_date,
        UPPER(TRIM(customer_status)) AS customer_status,
        UPPER(TRIM(customer_segment)) AS customer_segment,
        LOWER(TRIM(email)) AS email,
        TRIM(phone_number) AS phone_number,
        birth_date,
        TRIM(occupation) AS occupation,
        TRIM(income_band) AS income_band,
        UPPER(TRIM(kyc_status)) AS kyc_status,
        _batch_id,
        _source_file,
        _row_num,
        _ingested_at,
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
)

SELECT
    customer_id || '_' || CAST(_row_num AS VARCHAR) AS mismatch_key,
    'DUPLICATE_CUSTOMER' AS mismatch_category,
    'DUPLICATE_CUSTOMER_ID_CONFLICT' AS mismatch_reason,
    TRUE AS is_quarantined,
    customer_id,
    customer_name,
    city,
    registration_date,
    customer_status,
    customer_segment,
    email,
    phone_number,
    birth_date,
    occupation,
    income_band,
    kyc_status,
    _batch_id,
    _source_file,
    _row_num,
    _ingested_at
FROM ranked_customers
WHERE rn > 1
