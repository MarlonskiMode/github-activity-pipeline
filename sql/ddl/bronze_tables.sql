-- ============================================================
-- BRONZE (RAW) TABLES
-- Append-only. Stores full JSON as received from S3.
-- ============================================================

USE DATABASE github_activity;
USE SCHEMA bronze;
USE WAREHOUSE github_wh;

CREATE OR REPLACE TABLE bronze.raw_pull_requests (
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    source_file         VARCHAR,
    raw_data            VARIANT
);

CREATE OR REPLACE TABLE bronze.raw_issues (
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    source_file         VARCHAR,
    raw_data            VARIANT
);

CREATE OR REPLACE TABLE bronze.raw_commits (
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    source_file         VARCHAR,
    raw_data            VARIANT
);
