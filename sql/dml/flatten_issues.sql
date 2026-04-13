-- ============================================================
-- BRONZE → SILVER: Issues
-- Flatten JSON, deduplicate to latest version per issue.
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO silver.stg_issues AS tgt
USING (
    WITH label_agg AS (
        SELECT
            raw_data:id::NUMBER AS issue_id,
            LISTAGG(l.value:name::VARCHAR, ',')
                WITHIN GROUP (ORDER BY l.value:name::VARCHAR) AS labels
        FROM bronze.raw_issues,
        LATERAL FLATTEN(input => raw_data:labels, outer => true) l
        GROUP BY raw_data:id::NUMBER
    ),
    deduped AS (
        SELECT
            raw_data:id::NUMBER                   AS issue_id,
            raw_data:number::NUMBER               AS issue_number,
            'microsoft/vscode'                    AS repo_full_name,
            raw_data:title::VARCHAR               AS title,
            raw_data:state::VARCHAR               AS state,
            raw_data:state_reason::VARCHAR        AS state_reason,
            raw_data:created_at::TIMESTAMP_NTZ    AS created_at,
            raw_data:updated_at::TIMESTAMP_NTZ    AS updated_at,
            raw_data:closed_at::TIMESTAMP_NTZ     AS closed_at,
            raw_data:user.id::NUMBER              AS user_id,
            raw_data:user.login::VARCHAR          AS user_login,
            raw_data:assignee.login::VARCHAR      AS assignee_login,
            raw_data:comments::NUMBER             AS comments_count,
            ingestion_timestamp
        FROM bronze.raw_issues
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY raw_data:id::NUMBER
            ORDER BY ingestion_timestamp DESC
        ) = 1
    )
    SELECT d.*, la.labels
    FROM deduped d
    LEFT JOIN label_agg la ON d.issue_id = la.issue_id
) AS src
ON tgt.issue_id = src.issue_id
WHEN MATCHED AND src.updated_at > tgt.updated_at THEN
    UPDATE SET
        tgt.state               = src.state,
        tgt.state_reason        = src.state_reason,
        tgt.updated_at          = src.updated_at,
        tgt.closed_at           = src.closed_at,
        tgt.labels              = src.labels,
        tgt.assignee_login      = src.assignee_login,
        tgt.comments_count      = src.comments_count,
        tgt.ingestion_timestamp = src.ingestion_timestamp,
        tgt._loaded_at          = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (issue_id, issue_number, repo_full_name, title, state,
            state_reason, created_at, updated_at, closed_at, user_id,
            user_login, labels, assignee_login, comments_count, ingestion_timestamp)
    VALUES (src.issue_id, src.issue_number, src.repo_full_name, src.title,
            src.state, src.state_reason, src.created_at, src.updated_at,
            src.closed_at, src.user_id, src.user_login, src.labels,
            src.assignee_login, src.comments_count, src.ingestion_timestamp);
