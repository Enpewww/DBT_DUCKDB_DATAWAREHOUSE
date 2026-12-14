WITH date_spine AS (
    SELECT
        CAST(d AS DATE) AS full_date
    FROM GENERATE_SERIES(DATE '2016-01-01', DATE '2026-12-31', INTERVAL 1 DAY) AS t(d)
)

SELECT
    CAST(STRFTIME(full_date, '%Y%m%d') AS INTEGER) AS date_sk,
    full_date,
    CAST(EXTRACT(YEAR FROM full_date) AS INTEGER) AS year,
    CAST(EXTRACT(QUARTER FROM full_date) AS INTEGER) AS quarter,
    CAST(EXTRACT(MONTH FROM full_date) AS INTEGER) AS month,
    STRFTIME(full_date, '%B') AS month_name,
    CAST(EXTRACT(DAY FROM full_date) AS INTEGER) AS day,
    CAST(EXTRACT(ISODOW FROM full_date) AS INTEGER) AS day_of_week,
    STRFTIME(full_date, '%A') AS day_name,
    (EXTRACT(ISODOW FROM full_date) IN (6, 7)) AS is_weekend,
    (full_date = LAST_DAY(full_date)) AS is_month_end
FROM date_spine
