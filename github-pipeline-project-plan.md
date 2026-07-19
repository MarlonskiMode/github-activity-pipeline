# GitHub Activity Pipeline — Practice Project Plan

End-to-end pipeline mirroring the D&A team architecture:
**GitHub REST API → S3 → Airflow (local Docker → MWAA) → Snowflake (Bronze → Silver → Gold) → Power BI**

---

## Repo Structure

```
github-activity-pipeline/
├── dags/
│   └── github_activity_dag.py
├── scripts/
│   └── extract/
│       ├── __init__.py
│       ├── pull_requests.py
│       ├── issues.py
│       └── commits.py
├── sql/
│   ├── setup/                         # one-time Snowflake bootstrap
│   │   ├── 00_database_schemas.sql
│   │   ├── 01_external_stage.sql
│   │   └── seed_dim_date.sql
│   ├── ddl/
│   │   ├── bronze_tables.sql
│   │   ├── silver_tables.sql
│   │   └── gold_tables.sql
│   └── dml/                           # daily loads run by the DAG
│       ├── copy_raw_pull_requests.sql
│       ├── copy_raw_issues.sql
│       ├── copy_raw_commits.sql
│       ├── flatten_pull_requests.sql
│       ├── flatten_issues.sql
│       ├── flatten_commits.sql
│       ├── load_dim_user.sql
│       ├── load_dim_repo.sql
│       ├── load_fact_pull_requests.sql
│       ├── load_fact_issues.sql
│       └── load_fact_commits.sql
├── config/
│   ├── connections.yaml               # example Airflow connection notes
│   └── variables.yaml
├── docker-compose.yaml
├── Dockerfile
├── requirements.txt
├── .env.example
└── README.md
```

> Load/transform SQL lives under `sql/dml/` (executed by `SnowflakeOperator`).
> There is no separate `scripts/load` or `scripts/transform` package.

---

## Phase 1: GitHub API Extraction (Python)

**Target repo:** `microsoft/vscode` (high activity, guarantees daily new/updated records)

**Auth:** Personal Access Token (fine-grained, read-only)
- Generate at: https://github.com/settings/tokens?type=beta
- Scopes needed: `Public Repositories (read-only)`
- Store in env var `GITHUB_PAT` locally, Secrets Manager for MWAA

### Endpoints

| Endpoint | Update Pattern | Incremental Key |
|---|---|---|
| `/repos/microsoft/vscode/pulls?state=all&sort=updated` | New + state changes (open→merged) | `updated_at > last_run` |
| `/repos/microsoft/vscode/issues?state=all&sort=updated&since={last_run}` | New + state changes + label edits | `since` parameter (built-in) |
| `/repos/microsoft/vscode/commits?since={last_run}` | Append-only (new records) | `since` parameter (built-in) |

### Extraction Script Pattern

Each script should:
1. Read `last_run_timestamp` from a control table or Airflow variable
2. Call the API with pagination (GitHub returns 30 per page, max 100 with `per_page=100`)
3. Handle rate limiting (5,000 requests/hour with auth — check `X-RateLimit-Remaining` header)
4. Write raw JSON response to S3 as `{endpoint}/{YYYY-MM-DD}/{HH-MM-SS}.json`
5. Update `last_run_timestamp` on success

### Pagination Template

```python
import requests
import json
import boto3
from datetime import datetime

def extract_pull_requests(owner, repo, since, s3_bucket, s3_prefix):
    """Extract PRs updated since last run, write raw JSON to S3."""
    url = f"https://api.github.com/repos/{owner}/{repo}/pulls"
    headers = {
        "Authorization": f"Bearer {os.environ['GITHUB_PAT']}",
        "Accept": "application/vnd.github+json"
    }
    params = {
        "state": "all",
        "sort": "updated",
        "direction": "desc",
        "per_page": 100,
        "since": since  # ISO 8601 format
    }
    
    all_records = []
    page = 1
    
    while True:
        params["page"] = page
        response = requests.get(url, headers=headers, params=params)
        response.raise_for_status()
        
        # Check rate limit
        remaining = int(response.headers.get("X-RateLimit-Remaining", 0))
        if remaining < 100:
            # Log warning, optionally sleep until reset
            reset_time = int(response.headers.get("X-RateLimit-Reset", 0))
        
        data = response.json()
        if not data:
            break
        
        # Stop if we've gone past our since window
        # (PRs endpoint doesn't support since param natively)
        oldest_updated = data[-1].get("updated_at", "")
        if oldest_updated < since:
            # Keep only records updated after since
            data = [r for r in data if r.get("updated_at", "") >= since]
            all_records.extend(data)
            break
        
        all_records.extend(data)
        page += 1
    
    # Write to S3
    if all_records:
        s3 = boto3.client("s3")
        timestamp = datetime.utcnow().strftime("%Y-%m-%d/%H-%M-%S")
        key = f"{s3_prefix}/pull_requests/{timestamp}.json"
        s3.put_object(
            Bucket=s3_bucket,
            Key=key,
            Body=json.dumps(all_records),
            ContentType="application/json"
        )
    
    return len(all_records)
```

> **GHCP tip:** Point Copilot at this template and ask it to generate the issues and commits variants. The issues endpoint supports `since` natively; commits uses `since` as a query param. Let Copilot adapt the differences, then review what it changes.

---

## Phase 2: S3 Landing Zone

### Bucket Structure

```
s3://github-activity-pipeline/
├── raw/
│   ├── pull_requests/
│   │   └── 2026-04-13/
│   │       └── 14-30-00.json
│   ├── issues/
│   │   └── 2026-04-13/
│   │       └── 14-30-00.json
│   └── commits/
│       └── 2026-04-13/
│           └── 14-30-00.json
└── config/
    └── last_run.json
```

### Setup

```bash
# Create bucket (us-east-1 to match MWAA region)
aws s3 mb s3://github-activity-pipeline --region us-east-1
```

### Snowflake External Stage (connects S3 to Snowflake)

```sql
CREATE OR REPLACE STAGE github_activity_stage
  URL = 's3://github-activity-pipeline/raw/'
  STORAGE_INTEGRATION = github_activity_s3_integration
  FILE_FORMAT = (TYPE = 'JSON');
```

---

## Phase 3: Snowflake — Bronze Layer (Raw)

Raw JSON lands here exactly as received from the API. Append-only, partitioned by ingestion timestamp.

```sql
-- ============================================
-- BRONZE (RAW) TABLES
-- ============================================

CREATE OR REPLACE TABLE bronze.raw_pull_requests (
    ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    source_file         VARCHAR,
    raw_data            VARIANT  -- Full JSON record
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
```

### Loading from S3 (Snowpipe or COPY INTO)

```sql
-- Manual load (for dev/testing)
COPY INTO bronze.raw_pull_requests (source_file, raw_data)
FROM (
    SELECT
        METADATA$FILENAME,
        $1
    FROM @github_activity_stage/pull_requests/
)
FILE_FORMAT = (TYPE = 'JSON')
ON_ERROR = 'CONTINUE';

-- For automated continuous ingestion, set up Snowpipe:
CREATE OR REPLACE PIPE bronze.pull_requests_pipe
  AUTO_INGEST = TRUE
AS
COPY INTO bronze.raw_pull_requests (source_file, raw_data)
FROM (
    SELECT METADATA$FILENAME, $1
    FROM @github_activity_stage/pull_requests/
)
FILE_FORMAT = (TYPE = 'JSON');
```

---

## Phase 4: Snowflake — Silver Layer (Flattened/Staged)

Flatten JSON into tabular format. Deduplicate to keep latest version of each record.

```sql
-- ============================================
-- SILVER (STAGE) TABLES
-- ============================================

CREATE OR REPLACE TABLE silver.stg_pull_requests (
    pr_id               NUMBER,
    pr_number            NUMBER,
    repo_full_name       VARCHAR,
    title                VARCHAR,
    state                VARCHAR,       -- open, closed
    merged               BOOLEAN,
    created_at           TIMESTAMP_NTZ,
    updated_at           TIMESTAMP_NTZ,
    closed_at            TIMESTAMP_NTZ,
    merged_at            TIMESTAMP_NTZ,
    user_id              NUMBER,
    user_login           VARCHAR,
    draft                BOOLEAN,
    additions            NUMBER,
    deletions            NUMBER,
    changed_files        NUMBER,
    merge_commit_sha     VARCHAR,
    ingestion_timestamp  TIMESTAMP_NTZ,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE silver.stg_issues (
    issue_id             NUMBER,
    issue_number         NUMBER,
    repo_full_name       VARCHAR,
    title                VARCHAR,
    state                VARCHAR,       -- open, closed
    state_reason         VARCHAR,       -- completed, not_planned, reopened
    created_at           TIMESTAMP_NTZ,
    updated_at           TIMESTAMP_NTZ,
    closed_at            TIMESTAMP_NTZ,
    user_id              NUMBER,
    user_login           VARCHAR,
    labels               VARCHAR,       -- comma-separated
    assignee_login       VARCHAR,
    comments_count       NUMBER,
    ingestion_timestamp  TIMESTAMP_NTZ,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE silver.stg_commits (
    sha                  VARCHAR,
    repo_full_name       VARCHAR,
    message              VARCHAR,
    author_login         VARCHAR,
    author_email         VARCHAR,
    author_date          TIMESTAMP_NTZ,
    committer_login      VARCHAR,
    committer_date       TIMESTAMP_NTZ,
    additions            NUMBER,
    deletions            NUMBER,
    changed_files        NUMBER,
    ingestion_timestamp  TIMESTAMP_NTZ,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

### Flattening + Dedup (Bronze → Silver)

```sql
-- Pull Requests: flatten JSON, deduplicate to latest version per PR
MERGE INTO silver.stg_pull_requests AS tgt
USING (
    SELECT *
    FROM (
        SELECT
            raw_data:id::NUMBER                          AS pr_id,
            raw_data:number::NUMBER                      AS pr_number,
            raw_data:base.repo.full_name::VARCHAR        AS repo_full_name,
            raw_data:title::VARCHAR                      AS title,
            raw_data:state::VARCHAR                      AS state,
            raw_data:merged::BOOLEAN                     AS merged,
            raw_data:created_at::TIMESTAMP_NTZ           AS created_at,
            raw_data:updated_at::TIMESTAMP_NTZ           AS updated_at,
            raw_data:closed_at::TIMESTAMP_NTZ            AS closed_at,
            raw_data:merged_at::TIMESTAMP_NTZ            AS merged_at,
            raw_data:user.id::NUMBER                     AS user_id,
            raw_data:user.login::VARCHAR                 AS user_login,
            raw_data:draft::BOOLEAN                      AS draft,
            raw_data:additions::NUMBER                   AS additions,
            raw_data:deletions::NUMBER                   AS deletions,
            raw_data:changed_files::NUMBER               AS changed_files,
            raw_data:merge_commit_sha::VARCHAR           AS merge_commit_sha,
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
        tgt.state = src.state,
        tgt.merged = src.merged,
        tgt.updated_at = src.updated_at,
        tgt.closed_at = src.closed_at,
        tgt.merged_at = src.merged_at,
        tgt.draft = src.draft,
        tgt.additions = src.additions,
        tgt.deletions = src.deletions,
        tgt.changed_files = src.changed_files,
        tgt.merge_commit_sha = src.merge_commit_sha,
        tgt.ingestion_timestamp = src.ingestion_timestamp,
        tgt._loaded_at = CURRENT_TIMESTAMP()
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
```

> **GHCP tip:** Give Copilot the PR flatten SQL above and the raw JSON structure for issues/commits. Ask it to generate the MERGE statements for those two tables. Review the JSON path expressions carefully — that's where it's most likely to hallucinate field names.

---

## Phase 5: Snowflake — Gold Layer (Dimensional Model)

```sql
-- ============================================
-- GOLD (BI LAYER) — DIMENSIONS
-- ============================================

CREATE OR REPLACE TABLE gold.dim_user (
    user_key             NUMBER AUTOINCREMENT,
    user_id              NUMBER,        -- GitHub user ID (natural key)
    user_login           VARCHAR,
    first_seen_at        TIMESTAMP_NTZ,
    last_seen_at         TIMESTAMP_NTZ,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.dim_repo (
    repo_key             NUMBER AUTOINCREMENT,
    repo_full_name       VARCHAR,       -- e.g. microsoft/vscode
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.dim_date (
    date_key             NUMBER,        -- YYYYMMDD
    full_date            DATE,
    year                 NUMBER,
    quarter              NUMBER,
    month                NUMBER,
    month_name           VARCHAR,
    week_of_year         NUMBER,
    day_of_week          NUMBER,
    day_name             VARCHAR,
    is_weekend           BOOLEAN
);

-- ============================================
-- GOLD (BI LAYER) — FACTS
-- ============================================

CREATE OR REPLACE TABLE gold.fact_pull_requests (
    pr_key               NUMBER AUTOINCREMENT,
    pr_id                NUMBER,
    pr_number            NUMBER,
    repo_key             NUMBER REFERENCES gold.dim_repo(repo_key),
    user_key             NUMBER REFERENCES gold.dim_user(user_key),
    created_date_key     NUMBER REFERENCES gold.dim_date(date_key),
    merged_date_key      NUMBER,
    closed_date_key      NUMBER,
    state                VARCHAR,
    merged               BOOLEAN,
    draft                BOOLEAN,
    additions            NUMBER,
    deletions            NUMBER,
    changed_files        NUMBER,
    time_to_merge_hours  NUMBER,        -- derived: merged_at - created_at
    time_to_close_hours  NUMBER,        -- derived: closed_at - created_at
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.fact_issues (
    issue_key            NUMBER AUTOINCREMENT,
    issue_id             NUMBER,
    issue_number         NUMBER,
    repo_key             NUMBER REFERENCES gold.dim_repo(repo_key),
    user_key             NUMBER REFERENCES gold.dim_user(user_key),
    created_date_key     NUMBER REFERENCES gold.dim_date(date_key),
    closed_date_key      NUMBER,
    state                VARCHAR,
    state_reason         VARCHAR,
    labels               VARCHAR,
    comments_count       NUMBER,
    time_to_close_hours  NUMBER,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE OR REPLACE TABLE gold.fact_commits (
    commit_key           NUMBER AUTOINCREMENT,
    sha                  VARCHAR,
    repo_key             NUMBER REFERENCES gold.dim_repo(repo_key),
    author_user_key      NUMBER REFERENCES gold.dim_user(user_key),
    commit_date_key      NUMBER REFERENCES gold.dim_date(date_key),
    message              VARCHAR,
    additions            NUMBER,
    deletions            NUMBER,
    changed_files        NUMBER,
    _loaded_at           TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

### Dimension Load — dim_user (SCD Type 1)

```sql
-- Conformed user dimension built from ALL silver tables
-- This solves the "different users across endpoints" problem
MERGE INTO gold.dim_user AS tgt
USING (
    SELECT DISTINCT user_id, user_login
    FROM (
        SELECT user_id, user_login FROM silver.stg_pull_requests
        UNION
        SELECT user_id, user_login FROM silver.stg_issues
        -- Commits use author_login but no numeric ID from the API
        -- Handle separately or join on login
    )
) AS src
ON tgt.user_id = src.user_id
WHEN MATCHED THEN
    UPDATE SET
        tgt.user_login = src.user_login,
        tgt.last_seen_at = CURRENT_TIMESTAMP(),
        tgt._loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (user_id, user_login, first_seen_at, last_seen_at)
    VALUES (src.user_id, src.user_login, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());
```

### Dimension Load — dim_date (One-time generation)

```sql
-- Generate date dimension covering 2020-2027
INSERT INTO gold.dim_date
SELECT
    TO_NUMBER(TO_CHAR(d.full_date, 'YYYYMMDD'))  AS date_key,
    d.full_date,
    YEAR(d.full_date)                              AS year,
    QUARTER(d.full_date)                           AS quarter,
    MONTH(d.full_date)                             AS month,
    MONTHNAME(d.full_date)                         AS month_name,
    WEEKOFYEAR(d.full_date)                        AS week_of_year,
    DAYOFWEEK(d.full_date)                         AS day_of_week,
    DAYNAME(d.full_date)                           AS day_name,
    CASE WHEN DAYOFWEEK(d.full_date) IN (0, 6) THEN TRUE ELSE FALSE END AS is_weekend
FROM (
    SELECT DATEADD(DAY, SEQ4(), '2020-01-01')::DATE AS full_date
    FROM TABLE(GENERATOR(ROWCOUNT => 2922))  -- ~8 years
) d;
```

### Fact Load — fact_pull_requests

```sql
MERGE INTO gold.fact_pull_requests AS tgt
USING (
    SELECT
        pr.pr_id,
        pr.pr_number,
        r.repo_key,
        u.user_key,
        TO_NUMBER(TO_CHAR(pr.created_at, 'YYYYMMDD'))  AS created_date_key,
        TO_NUMBER(TO_CHAR(pr.merged_at, 'YYYYMMDD'))   AS merged_date_key,
        TO_NUMBER(TO_CHAR(pr.closed_at, 'YYYYMMDD'))   AS closed_date_key,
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
        tgt.state = src.state,
        tgt.merged = src.merged,
        tgt.merged_date_key = src.merged_date_key,
        tgt.closed_date_key = src.closed_date_key,
        tgt.draft = src.draft,
        tgt.additions = src.additions,
        tgt.deletions = src.deletions,
        tgt.changed_files = src.changed_files,
        tgt.time_to_merge_hours = src.time_to_merge_hours,
        tgt.time_to_close_hours = src.time_to_close_hours,
        tgt._loaded_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (pr_id, pr_number, repo_key, user_key, created_date_key,
            merged_date_key, closed_date_key, state, merged, draft,
            additions, deletions, changed_files, time_to_merge_hours,
            time_to_close_hours)
    VALUES (src.pr_id, src.pr_number, src.repo_key, src.user_key,
            src.created_date_key, src.merged_date_key, src.closed_date_key,
            src.state, src.merged, src.draft, src.additions, src.deletions,
            src.changed_files, src.time_to_merge_hours, src.time_to_close_hours);
```

---

## Phase 6: Airflow DAG

### Local Docker Setup

```yaml
# docker-compose.yaml (simplified for local dev)
version: '3.8'
x-airflow-common: &airflow-common
  image: apache/airflow:2.8.1-python3.11
  environment: &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
    GITHUB_PAT: ${GITHUB_PAT}
    AWS_ACCESS_KEY_ID: ${AWS_ACCESS_KEY_ID}
    AWS_SECRET_ACCESS_KEY: ${AWS_SECRET_ACCESS_KEY}
    SNOWFLAKE_ACCOUNT: ${SNOWFLAKE_ACCOUNT}
    SNOWFLAKE_USER: ${SNOWFLAKE_USER}
    SNOWFLAKE_PASSWORD: ${SNOWFLAKE_PASSWORD}
  volumes:
    - ./dags:/opt/airflow/dags
    - ./scripts:/opt/airflow/scripts
    - ./sql:/opt/airflow/sql
  depends_on:
    postgres:
      condition: service_healthy

services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]
      interval: 5s
      retries: 5

  airflow-init:
    <<: *airflow-common
    entrypoint: /bin/bash
    command:
      - -c
      - |
        airflow db migrate
        airflow users create \
          --username admin --password admin \
          --firstname Admin --lastname User \
          --role Admin --email admin@example.com
    restart: "no"

  airflow-webserver:
    <<: *airflow-common
    command: airflow webserver
    ports:
      - "8080:8080"
    restart: always

  airflow-scheduler:
    <<: *airflow-common
    command: airflow scheduler
    restart: always
```

### DAG Definition

```python
# dags/github_activity_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime, timedelta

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
    tags=["github", "copilot-practice"],
) as dag:

    # ---- EXTRACT (API → S3) ----
    extract_prs = PythonOperator(
        task_id="extract_pull_requests",
        python_callable=extract_pull_requests,  # from scripts/extract/
    )

    extract_issues = PythonOperator(
        task_id="extract_issues",
        python_callable=extract_issues,
    )

    extract_commits = PythonOperator(
        task_id="extract_commits",
        python_callable=extract_commits,
    )

    # ---- LOAD (S3 → Bronze) ----
    load_bronze_prs = SnowflakeOperator(
        task_id="load_bronze_pull_requests",
        sql="sql/dml/copy_raw_pull_requests.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_bronze_issues = SnowflakeOperator(
        task_id="load_bronze_issues",
        sql="sql/dml/copy_raw_issues.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_bronze_commits = SnowflakeOperator(
        task_id="load_bronze_commits",
        sql="sql/dml/copy_raw_commits.sql",
        snowflake_conn_id="snowflake_default",
    )

    # ---- TRANSFORM (Bronze → Silver) ----
    flatten_prs = SnowflakeOperator(
        task_id="flatten_pull_requests",
        sql="sql/dml/flatten_pull_requests.sql",
        snowflake_conn_id="snowflake_default",
    )

    flatten_issues = SnowflakeOperator(
        task_id="flatten_issues",
        sql="sql/dml/flatten_issues.sql",
        snowflake_conn_id="snowflake_default",
    )

    flatten_commits = SnowflakeOperator(
        task_id="flatten_commits",
        sql="sql/dml/flatten_commits.sql",
        snowflake_conn_id="snowflake_default",
    )

    # ---- TRANSFORM (Silver → Gold) ----
    load_dim_user = SnowflakeOperator(
        task_id="load_dim_user",
        sql="sql/dml/load_dim_user.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_dim_repo = SnowflakeOperator(
        task_id="load_dim_repo",
        sql="sql/dml/load_dim_repo.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_fact_prs = SnowflakeOperator(
        task_id="load_fact_pull_requests",
        sql="sql/dml/load_fact_pull_requests.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_fact_issues = SnowflakeOperator(
        task_id="load_fact_issues",
        sql="sql/dml/load_fact_issues.sql",
        snowflake_conn_id="snowflake_default",
    )

    load_fact_commits = SnowflakeOperator(
        task_id="load_fact_commits",
        sql="sql/dml/load_fact_commits.sql",
        snowflake_conn_id="snowflake_default",
    )

    # ---- DEPENDENCIES ----
    # Extract in parallel
    [extract_prs, extract_issues, extract_commits]

    # Load bronze after respective extract
    extract_prs >> load_bronze_prs >> flatten_prs
    extract_issues >> load_bronze_issues >> flatten_issues
    extract_commits >> load_bronze_commits >> flatten_commits

    # Dimensions load after all silver tables ready
    [flatten_prs, flatten_issues, flatten_commits] >> load_dim_user
    [flatten_prs, flatten_issues, flatten_commits] >> load_dim_repo

    # Facts load after dimensions
    [load_dim_user, load_dim_repo] >> load_fact_prs
    [load_dim_user, load_dim_repo] >> load_fact_issues
    [load_dim_user, load_dim_repo] >> load_fact_commits
```

### DAG Dependency Graph

```
extract_prs ──→ load_bronze_prs ──→ flatten_prs ──┐
extract_issues → load_bronze_issues → flatten_issues ──┤──→ load_dim_user ──┐
extract_commits → load_bronze_commits → flatten_commits ┤──→ load_dim_repo ──┤
                                                        │                    │
                                                        │   load_fact_prs  ←─┤
                                                        │   load_fact_issues ←┤
                                                        │   load_fact_commits←┘
```

---

## Phase 7: Power BI

### Connection

Connect Power BI Desktop to the Snowflake gold schema:
- Get Data → Snowflake
- Server: `{your_account}.snowflakecomputing.com`
- Warehouse: `{your_warehouse}`
- Database/Schema: point to `gold`

### Suggested Report Pages

**Page 1 — Activity Overview**
- Cards: Total PRs, Issues, Commits (current period)
- Line chart: Daily activity trend across all three
- Slicer: Date range

**Page 2 — Pull Request Analysis**
- Bar chart: PRs by state (open/closed/merged)
- Histogram: Time-to-merge distribution
- Table: Top contributors by PR count
- KPI: Median time-to-merge

**Page 3 — Contributor Analysis**
- Matrix: Users × activity type (PRs, issues, commits)
- Scatter: Commits vs PRs per user
- This mirrors the "which engineer is using the most/least" question Chandan raised

**Page 4 — Trends & Changes**
- Line: Week-over-week change in activity
- Highlight: New contributors appearing, inactive contributors dropping off
- This is the CDC story — showing how data changes over time

---

## Execution Order

| Step | What | Tool | Time Estimate |
|------|-------|------|---------------|
| 1 | Generate GitHub PAT, create AWS account, sign up for Snowflake trial | Browser | 30 min |
| 2 | Create S3 bucket and IAM user | AWS Console | 15 min |
| 3 | Run Snowflake DDL (bronze, silver, gold schemas + all tables) | Snowflake UI | 30 min |
| 4 | Write extraction scripts (use GHCP to generate from template) | VS Code + GHCP | 2-3 hrs |
| 5 | Test extraction manually — verify JSON lands in S3 | Terminal | 30 min |
| 6 | Write COPY INTO and MERGE SQL (use GHCP to adapt from PR template) | VS Code + GHCP | 2-3 hrs |
| 7 | Test full Bronze → Silver → Gold flow manually in Snowflake | Snowflake UI | 1 hr |
| 8 | Set up Docker Airflow, build DAG, test locally | Docker + VS Code | 2-3 hrs |
| 9 | Run DAG on two consecutive days, verify incremental loads | Docker Airflow | 2 days (passive) |
| 10 | Build Power BI report on gold layer | Power BI Desktop | 2-3 hrs |
| 11 | (Optional) Brief MWAA deployment to validate cloud execution | AWS Console | 1-2 hrs |

**Total active time: ~12-16 hours across a week**

---

## GHCP Usage Strategy

Use Copilot deliberately at each phase so you build a mental model of where it helps vs. where you need to verify:

| Phase | What to prompt GHCP for | What to verify yourself |
|-------|------------------------|----------------------|
| Extract scripts | Generate issues/commits variants from PR template | JSON field paths, pagination edge cases |
| S3 setup | IAM policy JSON, bucket lifecycle rules | Permissions actually working |
| Snowflake DDL | Generate silver/gold tables from bronze schema | Data types, nullable fields, key relationships |
| MERGE statements | Adapt PR merge to issues/commits | Join keys, dedup logic, update conditions |
| Airflow DAG | Task wiring, operator configs | Dependency order, connection IDs, file paths |
| Power BI | DAX measures for time-to-merge, period comparisons | Relationship model, filter context |

Keep notes on where Copilot saved time vs. where it needed correction. That's direct input for the metric definitions you'll work on with Priska.

---

## Lessons Learned (First Deployment)

A record of every real issue hit during the first build, so future deployments go faster.

---

### AWS / S3

**S3 bucket name propagation delay**
After deleting a bucket, AWS DNS can take several minutes to release the name globally. If `aws s3 mb` returns a conflict error immediately after deletion, either wait a few minutes or just use a different name. Appending initials (e.g. `github-activity-pipeline-mk`) avoids the wait entirely.

**IAM user vs IAM role**
The pipeline IAM user (`github-pipeline-user`) only needs `AmazonS3FullAccess`. All IAM role operations — including creating `snowflake-github-pipeline-role` and updating its trust policy — must be done through the AWS Console because the pipeline user has no IAM permissions. Don't try to do it via CLI.

**Snowflake storage integration trust policy**
After running `CREATE STORAGE INTEGRATION`, run `DESC INTEGRATION github_activity_s3_integration` to get the `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID`. These are unique per integration — paste them into the trust policy of the IAM role before testing the stage. The trust policy format is:
```json
{
  "Effect": "Allow",
  "Principal": { "AWS": "<STORAGE_AWS_IAM_USER_ARN>" },
  "Action": "sts:AssumeRole",
  "Condition": {
    "StringEquals": { "sts:ExternalId": "<STORAGE_AWS_EXTERNAL_ID>" }
  }
}
```

---

### Snowflake

**Account identifier format**
Do not use the `ORG-ACCOUNT` format (e.g. `MHKALTSF-BK71348`). Use the subdomain from your account URL instead. If your URL is `https://cgfktan-bk71348.snowflakecomputing.com`, your account identifier is `cgfktan-bk71348`.

**Password special characters in zshrc**
Passwords containing characters like `^`, `<`, `>`, `(`, `)`, `\`, `$` can be silently mangled when stored in `.zshrc`. Use a password that contains only alphanumerics and `-`, `_`, `!` when storing in shell environment variables.

**COPY INTO requires `STRIP_OUTER_ARRAY = TRUE`**
The extraction scripts write a JSON array `[{...}, {...}]` to S3. Without `STRIP_OUTER_ARRAY = TRUE`, Snowflake loads the entire array as a single VARIANT row instead of one row per record.
```sql
FILE_FORMAT = (TYPE = 'JSON', STRIP_OUTER_ARRAY = TRUE)
```

**Grant privileges explicitly after creating objects as ACCOUNTADMIN**
All DDL (tables, stages, schemas) was created while running as `ACCOUNTADMIN`, which means `pipeline_role` has no visibility into those objects by default even if it has schema-level USAGE. Run these grants once after the initial DDL:
```sql
USE ROLE ACCOUNTADMIN;
GRANT ALL ON ALL TABLES IN SCHEMA github_activity.bronze TO ROLE pipeline_role;
GRANT ALL ON ALL TABLES IN SCHEMA github_activity.silver TO ROLE pipeline_role;
GRANT ALL ON ALL TABLES IN SCHEMA github_activity.gold TO ROLE pipeline_role;
GRANT ALL ON ALL STAGES IN SCHEMA github_activity.bronze TO ROLE pipeline_role;
GRANT ALL ON FUTURE TABLES IN SCHEMA github_activity.bronze TO ROLE pipeline_role;
GRANT ALL ON FUTURE TABLES IN SCHEMA github_activity.silver TO ROLE pipeline_role;
GRANT ALL ON FUTURE TABLES IN SCHEMA github_activity.gold TO ROLE pipeline_role;
GRANT ALL ON FUTURE STAGES IN SCHEMA github_activity.bronze TO ROLE pipeline_role;
```

**`ARRAY_AGG` doesn't work as a window function in Snowflake**
The `flatten_issues.sql` MERGE originally used `ARRAY_AGG(label_name) OVER (PARTITION BY issue_id)` for label aggregation. Snowflake doesn't support `ARRAY_AGG` as a window function. Fix: use a separate CTE with `LISTAGG` + `LATERAL FLATTEN` and join it in:
```sql
WITH label_agg AS (
    SELECT raw_data:id::NUMBER AS issue_id,
           LISTAGG(f.value:name::VARCHAR, ',') AS labels
    FROM bronze.raw_issues,
    LATERAL FLATTEN(input => raw_data:labels) f
    GROUP BY 1
)
```

---

### Airflow / Docker

**Snowflake provider not in base image**
`apache/airflow:2.8.1-python3.11` does not include `apache-airflow-providers-snowflake`. Create a `Dockerfile` that extends the base image:
```dockerfile
FROM apache/airflow:2.8.1-python3.11
RUN pip install --no-cache-dir \
    apache-airflow-providers-snowflake==5.3.0 \
    snowflake-connector-python==3.6.0 \
    requests==2.31.0 \
    boto3==1.34.0
```
Then use `build: .` instead of `image:` in `docker-compose.yaml`.

**Test Connection is disabled by default**
The Airflow UI's "Test" button on connections fails silently unless you add this to `docker-compose.yaml`:
```yaml
AIRFLOW__CORE__TEST_CONNECTION: 'Enabled'
```

**`SnowflakeOperator` treats absolute SQL paths as Jinja templates**
Passing `sql="/opt/airflow/sql/dml/flatten_issues.sql"` causes a `TemplateNotFound` error. Fix: add `template_searchpath` to the DAG definition and use relative filenames in all operators:
```python
with DAG(..., template_searchpath="/opt/airflow/sql/dml") as dag:
    ...
    SnowflakeOperator(task_id="...", sql="flatten_issues.sql", ...)
```

**Snowflake connection must include database context in Extra JSON**
A fresh Snowflake session has no database/schema context unless it's set in the connection. Without it, `SnowflakeOperator` fails with `Table 'BRONZE.RAW_PULL_REQUESTS' does not exist` even though the table is there. Set the Extra JSON on the `snowflake_default` connection to:
```json
{
  "warehouse": "github_wh",
  "database": "github_activity",
  "role": "pipeline_role",
  "account": "cgfktan-bk71348",
  "insecure_mode": false,
  "schema": "bronze"
}
```
Note: the password field clears whenever you edit a connection in the Airflow UI — re-enter it every time you save.

---

### Power BI

**Server field is hostname only**
In the Get Data → Snowflake dialog, the Server field must be the bare hostname — no `https://`, no trailing slash:
```
cgfktan-bk71348.snowflakecomputing.com
```

**Use "Snowflake" auth, not Microsoft Account or KeyPair**
On the credentials screen, select **Snowflake** on the left sidebar and enter username/password. The KeyPair option requires a private key file that pipeline_user doesn't have configured.

**Top N page-level filter not supported natively**
Power BI's "Filters on this page" pane only supports Basic and Advanced filtering — not Top N. Top N is only available at the visual level. Workaround: add a calculated column to `DIM_USER`:
```dax
Commit Rank = RANKX(ALL(DIM_USER), CALCULATE(COUNT(FACT_COMMITS[SHA])),, DESC)
```
Then use that column in the page filter with Advanced filtering (`is less than or equal to 20`).

**Auto-detected relationships are usually correct but incomplete**
Power BI auto-detects most fact→dimension joins on matching column names, but misses some. Always go to Model view and manually verify all relationships after loading. Add inactive relationships for `CLOSED_DATE_KEY` and `MERGED_DATE_KEY` → `DIM_DATE[DATE_KEY]` to enable `USERELATIONSHIP()` in DAX when needed.
