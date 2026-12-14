-- Fails if joining gold.fct_transactions to dim_customer, dim_branch, and dim_date
-- causes any row fan-out or amount drift per currency, OR if Mart summaries fail
-- to reconcile 100% to gold.fct_transactions.

WITH fact_baseline AS (
    SELECT
        currency,
        COUNT(*) AS tx_count,
        SUM(amount) AS total_amount
    FROM {{ ref('fct_transactions') }}
    GROUP BY currency
),

star_joined AS (
    SELECT
        f.currency,
        COUNT(*) AS tx_count,
        SUM(f.amount) AS total_amount
    FROM {{ ref('fct_transactions') }} AS f
    INNER JOIN {{ ref('dim_customer') }} AS c
        ON f.customer_sk = c.customer_sk
    INNER JOIN {{ ref('dim_branch') }} AS b
        ON f.branch_sk = b.branch_sk
    INNER JOIN {{ ref('dim_date') }} AS d
        ON f.date_sk = d.date_sk
    GROUP BY f.currency
),

daily_mart AS (
    SELECT
        currency,
        SUM(tx_count) AS tx_count,
        SUM(total_amount) AS total_amount
    FROM {{ ref('mart_daily_transaction_summary') }}
    GROUP BY currency
),

customer_mart AS (
    SELECT
        currency,
        SUM(tx_count) AS tx_count,
        SUM(total_amount) AS total_amount
    FROM {{ ref('mart_customer_analytics') }}
    GROUP BY currency
),

star_join_failures AS (
    SELECT
        'STAR_JOIN_FANOUT' AS failure_type,
        COALESCE(f.currency, j.currency) AS currency,
        f.tx_count AS expected_count,
        j.tx_count AS actual_count,
        f.total_amount AS expected_amount,
        j.total_amount AS actual_amount
    FROM fact_baseline AS f
    FULL OUTER JOIN star_joined AS j
        ON f.currency = j.currency
    WHERE COALESCE(f.tx_count, -1) != COALESCE(j.tx_count, -2)
       OR COALESCE(f.total_amount, -1) != COALESCE(j.total_amount, -2)
),

daily_mart_failures AS (
    SELECT
        'DAILY_MART_RECONCILIATION' AS failure_type,
        COALESCE(f.currency, m.currency) AS currency,
        f.tx_count AS expected_count,
        m.tx_count AS actual_count,
        f.total_amount AS expected_amount,
        m.total_amount AS actual_amount
    FROM fact_baseline AS f
    FULL OUTER JOIN daily_mart AS m
        ON f.currency = m.currency
    WHERE COALESCE(f.tx_count, -1) != COALESCE(m.tx_count, -2)
       OR COALESCE(f.total_amount, -1) != COALESCE(m.total_amount, -2)
),

customer_mart_failures AS (
    SELECT
        'CUSTOMER_MART_RECONCILIATION' AS failure_type,
        COALESCE(f.currency, m.currency) AS currency,
        f.tx_count AS expected_count,
        m.tx_count AS actual_count,
        f.total_amount AS expected_amount,
        m.total_amount AS actual_amount
    FROM fact_baseline AS f
    FULL OUTER JOIN customer_mart AS m
        ON f.currency = m.currency
    WHERE COALESCE(f.tx_count, -1) != COALESCE(m.tx_count, -2)
       OR COALESCE(f.total_amount, -1) != COALESCE(m.total_amount, -2)
)

SELECT * FROM star_join_failures
UNION ALL
SELECT * FROM daily_mart_failures
UNION ALL
SELECT * FROM customer_mart_failures
