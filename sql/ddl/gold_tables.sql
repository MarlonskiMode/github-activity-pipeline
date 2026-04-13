-- ============================================================
-- GOLD (BI LAYER) — DIMENSIONS + FACTS
-- ============================================================

USE DATABASE github_activity;
USE SCHEMA gold;
USE WAREHOUSE github_wh;

-- ---- DIMENSIONS ----

CREATE OR REPLACE TABLE gold.dim_user (
    user_key        NUMBER AUTOINCREMENT PRIMARY KEY,
    user_id         NUMBER,
    user_login      VARCHAR,
    first_seen_at   TIMESTAMP_NTZ,
    last_seen_at    TIMESTAMP_NTZ,
    _loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.dim_repo (
    repo_key        NUMBER AUTOINCREMENT PRIMARY KEY,
    repo_full_name  VARCHAR,
    _loaded_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.dim_date (
    date_key        NUMBER PRIMARY KEY,
    full_date       DATE,
    year            NUMBER,
    quarter         NUMBER,
    month           NUMBER,
    month_name      VARCHAR,
    week_of_year    NUMBER,
    day_of_week     NUMBER,
    day_name        VARCHAR,
    is_weekend      BOOLEAN
);

-- ---- FACTS ----

CREATE OR REPLACE TABLE gold.fact_pull_requests (
    pr_key               NUMBER AUTOINCREMENT PRIMARY KEY,
    pr_id                NUMBER,
    pr_number            NUMBER,
    repo_key             NUMBER,
    user_key             NUMBER,
    created_date_key     NUMBER,
    merged_date_key      NUMBER,
    closed_date_key      NUMBER,
    state                VARCHAR,
    merged               BOOLEAN,
    draft                BOOLEAN,
    additions            NUMBER,
    deletions            NUMBER,
    changed_files        NUMBER,
    time_to_merge_hours  NUMBER,
    time_to_close_hours  NUMBER,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.fact_issues (
    issue_key            NUMBER AUTOINCREMENT PRIMARY KEY,
    issue_id             NUMBER,
    issue_number         NUMBER,
    repo_key             NUMBER,
    user_key             NUMBER,
    created_date_key     NUMBER,
    closed_date_key      NUMBER,
    state                VARCHAR,
    state_reason         VARCHAR,
    labels               VARCHAR,
    comments_count       NUMBER,
    time_to_close_hours  NUMBER,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.fact_commits (
    commit_key       NUMBER AUTOINCREMENT PRIMARY KEY,
    sha              VARCHAR,
    repo_key         NUMBER,
    author_user_key  NUMBER,
    commit_date_key  NUMBER,
    message          VARCHAR,
    additions        NUMBER,
    deletions        NUMBER,
    changed_files    NUMBER,
    _loaded_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
