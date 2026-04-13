-- ============================================================
-- SILVER (STAGED) TABLES
-- Flattened, deduplicated, typed. One row per record.
-- ============================================================

USE DATABASE github_activity;
USE SCHEMA silver;
USE WAREHOUSE github_wh;

CREATE OR REPLACE TABLE silver.stg_pull_requests (
    pr_id               NUMBER,
    pr_number           NUMBER,
    repo_full_name      VARCHAR,
    title               VARCHAR,
    state               VARCHAR,
    merged              BOOLEAN,
    created_at          TIMESTAMP_NTZ,
    updated_at          TIMESTAMP_NTZ,
    closed_at           TIMESTAMP_NTZ,
    merged_at           TIMESTAMP_NTZ,
    user_id             NUMBER,
    user_login          VARCHAR,
    draft               BOOLEAN,
    additions           NUMBER,
    deletions           NUMBER,
    changed_files       NUMBER,
    merge_commit_sha    VARCHAR,
    ingestion_timestamp TIMESTAMP_NTZ,
    _loaded_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE silver.stg_issues (
    issue_id            NUMBER,
    issue_number        NUMBER,
    repo_full_name      VARCHAR,
    title               VARCHAR,
    state               VARCHAR,
    state_reason        VARCHAR,
    created_at          TIMESTAMP_NTZ,
    updated_at          TIMESTAMP_NTZ,
    closed_at           TIMESTAMP_NTZ,
    user_id             NUMBER,
    user_login          VARCHAR,
    labels              VARCHAR,
    assignee_login      VARCHAR,
    comments_count      NUMBER,
    ingestion_timestamp TIMESTAMP_NTZ,
    _loaded_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE silver.stg_commits (
    sha                 VARCHAR,
    repo_full_name      VARCHAR,
    message             VARCHAR,
    author_login        VARCHAR,
    author_email        VARCHAR,
    author_date         TIMESTAMP_NTZ,
    committer_login     VARCHAR,
    committer_date      TIMESTAMP_NTZ,
    additions           NUMBER,
    deletions           NUMBER,
    changed_files       NUMBER,
    ingestion_timestamp TIMESTAMP_NTZ,
    _loaded_at          TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
