-- ============================================================
-- GOLD: Load fact_pull_requests
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO gold.fact_pull_requests AS tgt
USING (
    SELECT
        pr.pr_id,
        pr.pr_number,
        r.repo_key,
        u.user_key,
        TO_NUMBER(TO_CHAR(pr.created_at, 'YYYYMMDD'))  AS created_date_key,
        TO_NUMBER(TO_CHAR(pr.merged_at,  'YYYYMMDD'))  AS merged_date_key,
        TO_NUMBER(TO_CHAR(pr.closed_at,  'YYYYMMDD'))  AS closed_date_key,
        pr.state,
        pr.merged,
        pr.draft,
        pr.additions,
        pr.deletions,
        pr.changed_files,
        DATEDIFF('hour', pr.created_at, pr.merged_at)  AS time_to_merge_hours,
        DATEDIFF('hour', pr.created_at, pr.closed_at)  AS time_to_close_hours
    FROM silver.stg_pull_requests pr
    LEFT JOIN gold.dim_repo r ON pr.repo_full_name = r.repo_full_name
    LEFT JOIN gold.dim_user u ON pr.user_id = u.user_id
) AS src
ON tgt.pr_id = src.pr_id
WHEN MATCHED THEN
    UPDATE SET
        tgt.state               = src.state,
        tgt.merged              = src.merged,
        tgt.merged_date_key     = src.merged_date_key,
        tgt.closed_date_key     = src.closed_date_key,
        tgt.draft               = src.draft,
        tgt.additions           = src.additions,
        tgt.deletions           = src.deletions,
        tgt.changed_files       = src.changed_files,
        tgt.time_to_merge_hours = src.time_to_merge_hours,
        tgt.time_to_close_hours = src.time_to_close_hours,
        tgt._loaded_at          = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (pr_id, pr_number, repo_key, user_key, created_date_key,
            merged_date_key, closed_date_key, state, merged, draft,
            additions, deletions, changed_files,
            time_to_merge_hours, time_to_close_hours)
    VALUES (src.pr_id, src.pr_number, src.repo_key, src.user_key,
            src.created_date_key, src.merged_date_key, src.closed_date_key,
            src.state, src.merged, src.draft, src.additions, src.deletions,
            src.changed_files, src.time_to_merge_hours, src.time_to_close_hours);
