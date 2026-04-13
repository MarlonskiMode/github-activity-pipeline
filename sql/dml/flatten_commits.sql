-- ============================================================
-- BRONZE → SILVER: Commits
-- Flatten JSON. SHA is natural key (append-only source).
-- ============================================================

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

MERGE INTO silver.stg_commits AS tgt
USING (
    SELECT
        raw_data:sha::VARCHAR                           AS sha,
        'microsoft/vscode'                             AS repo_full_name,
        raw_data:commit.message::VARCHAR               AS message,
        raw_data:author.login::VARCHAR                 AS author_login,
        raw_data:commit.author.email::VARCHAR          AS author_email,
        raw_data:commit.author.date::TIMESTAMP_NTZ     AS author_date,
        raw_data:committer.login::VARCHAR              AS committer_login,
        raw_data:commit.committer.date::TIMESTAMP_NTZ  AS committer_date,
        raw_data:stats.additions::NUMBER               AS additions,
        raw_data:stats.deletions::NUMBER               AS deletions,
        raw_data:stats.total::NUMBER                   AS changed_files,
        ingestion_timestamp
    FROM bronze.raw_commits
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY raw_data:sha::VARCHAR
        ORDER BY ingestion_timestamp DESC
    ) = 1
) AS src
ON tgt.sha = src.sha
WHEN NOT MATCHED THEN
    INSERT (sha, repo_full_name, message, author_login, author_email,
            author_date, committer_login, committer_date,
            additions, deletions, changed_files, ingestion_timestamp)
    VALUES (src.sha, src.repo_full_name, src.message, src.author_login,
            src.author_email, src.author_date, src.committer_login,
            src.committer_date, src.additions, src.deletions,
            src.changed_files, src.ingestion_timestamp);
