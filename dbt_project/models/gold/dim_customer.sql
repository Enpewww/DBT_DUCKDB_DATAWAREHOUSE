WITH clean_customers AS (
    SELECT
        {{ safe_surrogate_key(['customer_id']) }} AS customer_sk,
        customer_id,
        customer_name,
        city,
        registration_date,
        customer_status,
        is_active,
        customer_segment,
        email,
        phone_number,
        phone_digits,
        birth_date,
        occupation,
        income_band,
        kyc_status,
        FALSE AS is_unknown_member,
        _batch_id,
        _ingested_at
    FROM {{ ref('stg_customers') }}
),

unknown_member AS (
    SELECT
        CAST(-1 AS BIGINT) AS customer_sk,
        'UNKNOWN' AS customer_id,
        'Unknown Customer' AS customer_name,
        'UNKNOWN' AS city,
        CAST(NULL AS DATE) AS registration_date,
        'UNKNOWN' AS customer_status,
        FALSE AS is_active,
        'UNKNOWN' AS customer_segment,
        CAST(NULL AS VARCHAR) AS email,
        CAST(NULL AS VARCHAR) AS phone_number,
        CAST(NULL AS VARCHAR) AS phone_digits,
        CAST(NULL AS DATE) AS birth_date,
        'UNKNOWN' AS occupation,
        'UNKNOWN' AS income_band,
        'UNKNOWN' AS kyc_status,
        TRUE AS is_unknown_member,
        CAST(NULL AS VARCHAR) AS _batch_id,
        CAST(NULL AS TIMESTAMP WITH TIME ZONE) AS _ingested_at
)

SELECT * FROM clean_customers
UNION ALL
SELECT * FROM unknown_member
