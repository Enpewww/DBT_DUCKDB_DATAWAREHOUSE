WITH deduped AS (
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
        _ingested_at
    FROM {{ source('raw', 'customers') }}
    {{ deduplicate_by_key(
        'TRIM(customer_id)',
        [
            "CASE UPPER(TRIM(kyc_status)) WHEN 'VERIFIED' THEN 1 WHEN 'PENDING' THEN 2 WHEN 'REJECTED' THEN 3 ELSE 4 END",
            "CASE UPPER(TRIM(customer_status)) WHEN 'ACTIVE' THEN 1 ELSE 2 END",
            'registration_date DESC',
            '_row_num ASC'
        ]
    ) }}
)

SELECT
    customer_id,
    customer_name,
    city,
    registration_date,
    customer_status,
    (customer_status = 'ACTIVE') AS is_active,
    customer_segment,
    email,
    phone_number,
    REGEXP_REPLACE(phone_number, '[^0-9]', '', 'g') AS phone_digits,
    birth_date,
    occupation,
    income_band,
    kyc_status,
    _batch_id,
    _source_file,
    _row_num,
    _ingested_at
FROM deduped
