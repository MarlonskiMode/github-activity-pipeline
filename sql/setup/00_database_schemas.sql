-- ============================================================
-- ONE-TIME SETUP: database, warehouse, schemas
-- Run in Snowflake before DDL / DML.
-- ============================================================

CREATE DATABASE IF NOT EXISTS github_activity;
CREATE WAREHOUSE IF NOT EXISTS github_wh
  WITH WAREHOUSE_SIZE = 'XSMALL'
       AUTO_SUSPEND = 60
       AUTO_RESUME = TRUE
       INITIALLY_SUSPENDED = TRUE;

USE DATABASE github_activity;
USE WAREHOUSE github_wh;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
