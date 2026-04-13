-- ============================================================
-- GOLD: Load fact_issues
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO gold.fact_issues AS tgt
USING (
    SELECT
        i.issue_id,
        i.issue_number,
        r.repo_key,
        u.user_key,
        TO_NUMBER(TO_CHAR(i.created_at, 'YYYYMMDD'))  AS created_date_key,
        TO_NUMBER(TO_CHAR(i.closed_at,  'YYYYMMDD'))  AS closed_date_key,
        i.state,
        i.state_reason,
        i.labels,
        i.comments_count,
        DATEDIFF('hour', i.created_at, i.closed_at)   AS time_to_close_hours
    FROM silver.stg_issues i
    LEFT JOIN gold.dim_repo r ON i.repo_full_name = r.repo_full_name
    LEFT JOIN gold.dim_user u ON i.user_id = u.user_id
) AS src
ON tgt.issue_id = src.issue_id
WHEN MATCHED THEN
    UPDATE SET
        tgt.state               = src.state,
        tgt.state_reason        = src.state_reason,
        tgt.closed_date_key     = src.closed_date_key,
        tgt.labels              = src.labels,
        tgt.comments_count      = src.comments_count,
        tgt.time_to_close_hours = src.time_to_close_hours,
        tgt._loaded_at          = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (issue_id, issue_number, repo_key, user_key, created_date_key,
            closed_date_key, state, state_reason, labels,
            comments_count, time_to_close_hours)
    VALUES (src.issue_id, src.issue_number, src.repo_key, src.user_key,
            src.created_date_key, src.closed_date_key, src.state,
            src.state_reason, src.labels, src.comments_count,
            src.time_to_close_hours);
