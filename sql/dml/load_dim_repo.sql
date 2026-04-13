-- ============================================================
-- GOLD: Load dim_repo (SCD Type 1)
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO gold.dim_repo AS tgt
USING (
    SELECT DISTINCT repo_full_name
    FROM (
        SELECT repo_full_name FROM silver.stg_pull_requests
        UNION
        SELECT repo_full_name FROM silver.stg_issues
        UNION
        SELECT repo_full_name FROM silver.stg_commits
    )
) AS src
ON tgt.repo_full_name = src.repo_full_name
WHEN NOT MATCHED THEN
    INSERT (repo_full_name) VALUES (src.repo_full_name);
