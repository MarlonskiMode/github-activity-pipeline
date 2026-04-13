-- ============================================================
-- BRONZE → SILVER: Pull Requests
-- Flatten JSON, deduplicate to latest version per PR.
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO silver.stg_pull_requests AS tgt
USING (
    SELECT *
    FROM (
        SELECT
            raw_data:id::NUMBER                   AS pr_id,
            raw_data:number::NUMBER               AS pr_number,
            'microsoft/vscode'                    AS repo_full_name,
            raw_data:title::VARCHAR               AS title,
            raw_data:state::VARCHAR               AS state,
            raw_data:merged::BOOLEAN              AS merged,
            raw_data:created_at::TIMESTAMP_NTZ    AS created_at,
            raw_data:updated_at::TIMESTAMP_NTZ    AS updated_at,
            raw_data:closed_at::TIMESTAMP_NTZ     AS closed_at,
            raw_data:merged_at::TIMESTAMP_NTZ     AS merged_at,
            raw_data:user.id::NUMBER              AS user_id,
            raw_data:user.login::VARCHAR          AS user_login,
            raw_data:draft::BOOLEAN               AS draft,
            raw_data:additions::NUMBER            AS additions,
            raw_data:deletions::NUMBER            AS deletions,
            raw_data:changed_files::NUMBER        AS changed_files,
            raw_data:merge_commit_sha::VARCHAR    AS merge_commit_sha,
            ingestion_timestamp,
            ROW_NUMBER() OVER (
                PARTITION BY raw_data:id::NUMBER
                ORDER BY ingestion_timestamp DESC
            ) AS rn
        FROM bronze.raw_pull_requests
    )
    WHERE rn = 1
) AS src
ON tgt.pr_id = src.pr_id
WHEN MATCHED AND src.updated_at > tgt.updated_at THEN
    UPDATE SET
        tgt.state               = src.state,
        tgt.merged              = src.merged,
        tgt.updated_at          = src.updated_at,
        tgt.closed_at           = src.closed_at,
        tgt.merged_at           = src.merged_at,
        tgt.draft               = src.draft,
        tgt.additions           = src.additions,
        tgt.deletions           = src.deletions,
        tgt.changed_files       = src.changed_files,
        tgt.merge_commit_sha    = src.merge_commit_sha,
        tgt.ingestion_timestamp = src.ingestion_timestamp,
        tgt._loaded_at          = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (pr_id, pr_number, repo_full_name, title, state, merged,
            created_at, updated_at, closed_at, merged_at, user_id,
            user_login, draft, additions, deletions, changed_files,
            merge_commit_sha, ingestion_timestamp)
    VALUES (src.pr_id, src.pr_number, src.repo_full_name, src.title,
            src.state, src.merged, src.created_at, src.updated_at,
            src.closed_at, src.merged_at, src.user_id, src.user_login,
            src.draft, src.additions, src.deletions, src.changed_files,
            src.merge_commit_sha, src.ingestion_timestamp);
