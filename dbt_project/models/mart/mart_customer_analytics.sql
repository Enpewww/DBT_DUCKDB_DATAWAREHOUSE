WITH customer_cohorts AS (
    SELECT
        customer_segment,
        kyc_status,
        customer_status,
        city,
        COUNT(*) AS customer_count
    FROM {{ ref('dim_customer') }}
    GROUP BY
        customer_segment,
        kyc_status,
        customer_status,
        city
),

tx_by_cohort_currency AS (
    SELECT
        c.customer_segment,
        c.kyc_status,
        c.customer_status,
        c.city,
        f.currency,
        COUNT(DISTINCT f.customer_sk) AS active_transacting_customers,
        COUNT(*) AS tx_count,
        SUM(f.amount) AS total_amount,
        ROUND(AVG(f.amount), 2) AS avg_amount,
        SUM(CASE WHEN f.is_fraud THEN 1 ELSE 0 END) AS fraud_tx_count
    FROM {{ ref('fct_transactions') }} AS f
    INNER JOIN {{ ref('dim_customer') }} AS c
        ON f.customer_sk = c.customer_sk
    GROUP BY
        c.customer_segment,
        c.kyc_status,
        c.customer_status,
        c.city,
        f.currency
)

SELECT
    t.customer_segment,
    t.kyc_status,
    t.customer_status,
    t.city,
    t.currency,
    co.customer_count,
    t.active_transacting_customers,
    t.tx_count,
    t.total_amount,
    t.avg_amount,
    t.fraud_tx_count
FROM tx_by_cohort_currency AS t
INNER JOIN customer_cohorts AS co
    ON t.customer_segment = co.customer_segment
   AND t.kyc_status = co.kyc_status
   AND t.customer_status = co.customer_status
   AND t.city = co.city
