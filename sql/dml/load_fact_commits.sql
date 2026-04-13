-- ============================================================
-- GOLD: Load fact_commits
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO gold.fact_commits AS tgt
USING (
    SELECT
        c.sha,
        r.repo_key,
        u.user_key                                         AS author_user_key,
        TO_NUMBER(TO_CHAR(c.author_date, 'YYYYMMDD'))      AS commit_date_key,
        c.message,
        c.additions,
        c.deletions,
        c.changed_files
    FROM silver.stg_commits c
    LEFT JOIN gold.dim_repo r ON c.repo_full_name = r.repo_full_name
    LEFT JOIN gold.dim_user u ON c.author_login = u.user_login
) AS src
ON tgt.sha = src.sha
WHEN NOT MATCHED THEN
    INSERT (sha, repo_key, author_user_key, commit_date_key,
            message, additions, deletions, changed_files)
    VALUES (src.sha, src.repo_key, src.author_user_key, src.commit_date_key,
            src.message, src.additions, src.deletions, src.changed_files);

