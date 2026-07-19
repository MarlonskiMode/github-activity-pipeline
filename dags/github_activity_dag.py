"""Daily GitHub activity pipeline: extract → bronze → silver → gold.

One-time Snowflake bootstrap (database, stage, DDL, dim_date seed) lives under
sql/setup/ and sql/ddl/ — run those manually before enabling this DAG.
"""

import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

# Make scripts importable from the Airflow container
sys.path.insert(0, "/opt/airflow/scripts")

from extract.pull_requests import extract_pull_requests
from extract.issues import extract_issues
from extract.commits import extract_commits

default_args = {
    "owner": "marlon",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="github_activity_pipeline",
    default_args=default_args,
    description="GitHub API → S3 → Snowflake (Bronze → Silver → Gold)",
    schedule_interval="@daily",
    start_date=datetime(2026, 4, 13),
    catchup=False,
    tags=["github", "pipeline"],
    template_searchpath="/opt/airflow/sql/dml",
) as dag:

    def run_extract_prs(**context):
        since = context["data_interval_start"].isoformat()
        return extract_pull_requests(since)

    def run_extract_issues(**context):
        since = context["data_interval_start"].isoformat()
        return extract_issues(since)

    def run_extract_commits(**context):
        since = context["data_interval_start"].isoformat()
        return extract_commits(since)

    # ---- EXTRACT ----
    extract_prs = PythonOperator(
        task_id="extract_pull_requests",
        python_callable=run_extract_prs,
    )

    extract_issues_task = PythonOperator(
        task_id="extract_issues",
        python_callable=run_extract_issues,
    )

    extract_commits_task = PythonOperator(
        task_id="extract_commits",
        python_callable=run_extract_commits,
    )

    # ---- LOAD BRONZE ----
    load_bronze_prs = SnowflakeOperator(
        task_id="load_bronze_pull_requests",
        sql="copy_raw_pull_requests.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_bronze_issues = SnowflakeOperator(
        task_id="load_bronze_issues",
        sql="copy_raw_issues.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_bronze_commits = SnowflakeOperator(
        task_id="load_bronze_commits",
        sql="copy_raw_commits.sql",
        snowflake_conn_id="snowflake_default",
    )

    # ---- FLATTEN (Bronze → Silver) ----
    flatten_prs = SnowflakeOperator(
        task_id="flatten_pull_requests",
        sql="flatten_pull_requests.sql",
        snowflake_conn_id="snowflake_default",
    )

    flatten_issues = SnowflakeOperator(
        task_id="flatten_issues",
        sql="flatten_issues.sql",
        snowflake_conn_id="snowflake_default",
    )

    flatten_commits = SnowflakeOperator(
        task_id="flatten_commits",
        sql="flatten_commits.sql",
        snowflake_conn_id="snowflake_default",
    )

    # ---- DIMENSIONS (Silver → Gold) ----
    load_dim_user = SnowflakeOperator(
        task_id="load_dim_user",
        sql="load_dim_user.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_dim_repo = SnowflakeOperator(
        task_id="load_dim_repo",
        sql="load_dim_repo.sql",
        snowflake_conn_id="snowflake_default",
    )

    # ---- FACTS ----
    load_fact_prs = SnowflakeOperator(
        task_id="load_fact_pull_requests",
        sql="load_fact_pull_requests.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_fact_issues = SnowflakeOperator(
        task_id="load_fact_issues",
        sql="load_fact_issues.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_fact_commits = SnowflakeOperator(
        task_id="load_fact_commits",
        sql="load_fact_commits.sql",
        snowflake_conn_id="snowflake_default",
    )

    # ---- DEPENDENCIES ----
    extract_prs >> load_bronze_prs >> flatten_prs
    extract_issues_task >> load_bronze_issues >> flatten_issues
    extract_commits_task >> load_bronze_commits >> flatten_commits

    [flatten_prs, flatten_issues, flatten_commits] >> load_dim_user
    [flatten_prs, flatten_issues, flatten_commits] >> load_dim_repo

    [load_dim_user, load_dim_repo] >> load_fact_prs
    [load_dim_user, load_dim_repo] >> load_fact_issues
    [load_dim_user, load_dim_repo] >> load_fact_commits
