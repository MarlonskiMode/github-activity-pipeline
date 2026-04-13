-- ============================================================
-- GOLD: Load dim_user (SCD Type 1)
-- Conformed from all silver tables.
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO gold.dim_user AS tgt
USING (
    SELECT DISTINCT user_id, user_login
    FROM (
        SELECT user_id, user_login FROM silver.stg_pull_requests WHERE user_id IS NOT NULL
        UNION
        SELECT user_id, user_login FROM silver.stg_issues WHERE user_id IS NOT NULL
    )
) AS src
ON tgt.user_id = src.user_id
WHEN MATCHED THEN
    UPDATE SET
        tgt.user_login   = src.user_login,
        tgt.last_seen_at = CURRENT_TIMESTAMP(),
        tgt._loaded_at   = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (user_id, user_login, first_seen_at, last_seen_at)
    VALUES (src.user_id, src.user_login, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());
