-- Fails if any Bronze -> Silver + Quarantine -> Gold row count
-- or currency-level SUM(amount) fails to reconcile 100%.

WITH row_count_checks AS (
    SELECT
        entity_name,
        bronze_to_silver_variance,
        silver_to_gold_variance,
        reconciliation_status
    FROM {{ ref('mart_dq_reconciliation_audit') }}
    WHERE bronze_to_silver_variance != 0
       OR silver_to_gold_variance != 0
       OR reconciliation_status != 'RECONCILED'
),

bronze_valid_currency AS (
    SELECT
        UPPER(TRIM(currency)) AS currency,
        COUNT(*) AS tx_count,
        SUM(amount) AS total_amount
    FROM (
        SELECT
            TRIM(transaction_id) AS transaction_id,
            currency,
            amount
        FROM {{ source('raw', 'transactions') }}
        {{ deduplicate_by_key(
            'TRIM(transaction_id)',
            ['updated_at DESC', '_ingested_at DESC', '_row_num ASC']
        ) }}
    )
    WHERE amount IS NOT NULL
      AND amount > 0
    GROUP BY UPPER(TRIM(currency))
),

silver_currency AS (
    SELECT
        currency,
        COUNT(*) AS tx_count,
        SUM(amount) AS total_amount
    FROM {{ ref('stg_transactions') }}
    GROUP BY currency
),

gold_currency AS (
    SELECT
        currency,
        COUNT(*) AS tx_count,
        SUM(amount) AS total_amount
    FROM {{ ref('fct_transactions') }}
    GROUP BY currency
),

currency_checks AS (
    SELECT
        COALESCE(b.currency, s.currency, g.currency) AS currency,
        b.tx_count AS bronze_valid_count,
        s.tx_count AS silver_count,
        g.tx_count AS gold_count,
        b.total_amount AS bronze_valid_amount,
        s.total_amount AS silver_amount,
        g.total_amount AS gold_amount
    FROM bronze_valid_currency AS b
    FULL OUTER JOIN silver_currency AS s
        ON b.currency = s.currency
    FULL OUTER JOIN gold_currency AS g
        ON COALESCE(b.currency, s.currency) = g.currency
    WHERE COALESCE(b.tx_count, -1) != COALESCE(s.tx_count, -2)
       OR COALESCE(s.tx_count, -1) != COALESCE(g.tx_count, -2)
       OR COALESCE(b.total_amount, -1) != COALESCE(s.total_amount, -2)
       OR COALESCE(s.total_amount, -1) != COALESCE(g.total_amount, -2)
)

SELECT
    'ROW_COUNT_VARIANCE' AS failure_type,
    entity_name AS subject,
    CAST(bronze_to_silver_variance AS VARCHAR) || '|' || CAST(silver_to_gold_variance AS VARCHAR) AS detail
FROM row_count_checks

UNION ALL

SELECT
    'CURRENCY_AMOUNT_VARIANCE' AS failure_type,
    currency AS subject,
    'bronze=' || CAST(bronze_valid_amount AS VARCHAR)
        || ', silver=' || CAST(silver_amount AS VARCHAR)
        || ', gold=' || CAST(gold_amount AS VARCHAR) AS detail
FROM currency_checks
