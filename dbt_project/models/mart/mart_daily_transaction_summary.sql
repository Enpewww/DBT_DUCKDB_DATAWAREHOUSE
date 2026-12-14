SELECT
    d.full_date AS transaction_date,
    f.currency,
    f.transaction_status,
    b.region,
    b.is_active AS is_active_branch,
    COUNT(*) AS tx_count,
    COUNT(DISTINCT f.customer_sk) AS distinct_customers,
    SUM(f.amount) AS total_amount,
    ROUND(AVG(f.amount), 2) AS avg_amount,
    SUM(CASE WHEN f.is_fraud THEN 1 ELSE 0 END) AS fraud_tx_count,
    SUM(CASE WHEN f.is_late_updated THEN 1 ELSE 0 END) AS late_updated_tx_count,
    SUM(CASE WHEN f.is_broken_customer_fk OR f.is_broken_branch_fk THEN 1 ELSE 0 END) AS broken_fk_tx_count
FROM {{ ref('fct_transactions') }} AS f
INNER JOIN {{ ref('dim_date') }} AS d
    ON f.date_sk = d.date_sk
INNER JOIN {{ ref('dim_branch') }} AS b
    ON f.branch_sk = b.branch_sk
GROUP BY
    d.full_date,
    f.currency,
    f.transaction_status,
    b.region,
    b.is_active
