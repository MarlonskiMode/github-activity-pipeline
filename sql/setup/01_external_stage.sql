-- ============================================================
-- ONE-TIME SETUP: S3 external stage used by COPY INTO (bronze)
--
-- Prerequisites:
--   1. S3 bucket with prefix raw/ (see README)
--   2. Snowflake storage integration pointing at that bucket
--
-- Replace the URL / integration name to match your account.
-- ============================================================

USE DATABASE github_activity;
USE SCHEMA bronze;
USE WAREHOUSE github_wh;

-- Example storage integration (run once; needs ACCOUNTADMIN):
-- CREATE OR REPLACE STORAGE INTEGRATION github_activity_s3_integration
--   TYPE = EXTERNAL_STAGE
--   STORAGE_PROVIDER = 'S3'
--   ENABLED = TRUE
--   STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<account-id>:role/<snowflake-role>'
--   STORAGE_ALLOWED_LOCATIONS = ('s3://github-activity-pipeline-mk/raw/');

CREATE OR REPLACE STAGE bronze.github_activity_stage
  URL = 's3://github-activity-pipeline-mk/raw/'
  STORAGE_INTEGRATION = github_activity_s3_integration
  FILE_FORMAT = (TYPE = 'JSON');
