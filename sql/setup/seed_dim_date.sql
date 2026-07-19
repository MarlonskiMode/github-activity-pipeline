-- ============================================================
-- ONE-TIME SETUP: Populate gold.dim_date (covers 2020-2030)
-- Not part of the daily Airflow DAG — run after gold DDL.
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

INSERT INTO gold.dim_date
SELECT
    TO_NUMBER(TO_CHAR(d.full_date, 'YYYYMMDD'))                          AS date_key,
    d.full_date,
    YEAR(d.full_date)                                                    AS year,
    QUARTER(d.full_date)                                                 AS quarter,
    MONTH(d.full_date)                                                   AS month,
    MONTHNAME(d.full_date)                                               AS month_name,
    WEEKOFYEAR(d.full_date)                                              AS week_of_year,
    DAYOFWEEK(d.full_date)                                               AS day_of_week,
    DAYNAME(d.full_date)                                                 AS day_name,
    CASE WHEN DAYOFWEEK(d.full_date) IN (0, 6) THEN TRUE ELSE FALSE END  AS is_weekend
FROM (
    SELECT DATEADD(DAY, SEQ4(), '2020-01-01')::DATE AS full_date
    FROM TABLE(GENERATOR(ROWCOUNT => 3653))  -- 2020-01-01 to 2029-12-31
) d;
