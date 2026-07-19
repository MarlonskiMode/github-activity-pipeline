# GitHub Activity Pipeline

End-to-end practice pipeline:

**GitHub REST API → S3 → Airflow (Docker) → Snowflake (Bronze → Silver → Gold) → Power BI**

Source repo: `microsoft/vscode` (PRs, issues, commits).

## Layout

```
dags/                     Airflow DAG (daily orchestration)
scripts/extract/          Python extractors → S3 raw JSON
sql/
  setup/                  One-time Snowflake bootstrap + dim_date seed
  ddl/                    Bronze / silver / gold table definitions
  dml/                    Daily COPY, flatten, dimension & fact loads
config/                   Example Airflow connection / variable notes
docker-compose.yaml       Local Airflow (webserver + scheduler + Postgres)
```

Transforms and S3→Snowflake loads live in `sql/dml/` and are run by the DAG via `SnowflakeOperator`. There is no separate `scripts/load` or `scripts/transform` package.

## Prerequisites

- Docker + Docker Compose
- GitHub fine-grained PAT (public repos read-only) in `GITHUB_PAT`
- AWS credentials with write access to the landing bucket
- Snowflake account with a storage integration to that bucket

## Quick start

1. Copy env template and fill secrets:

   ```bash
   cp .env.example .env
   ```

2. In Snowflake, run setup then DDL (once):

   ```text
   sql/setup/00_database_schemas.sql
   sql/setup/01_external_stage.sql   # after storage integration exists
   sql/ddl/bronze_tables.sql
   sql/ddl/silver_tables.sql
   sql/ddl/gold_tables.sql
   sql/setup/seed_dim_date.sql       # one-time calendar seed (not in the DAG)
   ```

3. Create the Airflow Snowflake connection `snowflake_default` (see `config/connections.yaml`).

4. Start Airflow:

   ```bash
   docker compose up --build
   ```

   UI: http://localhost:8080 — `admin` / `admin`

5. Trigger `github_activity_pipeline` (or wait for `@daily`).

## Daily DAG flow

```text
extract_*  →  COPY INTO bronze  →  flatten (silver)  →  dims  →  facts
```

`dim_date` is seeded once via `sql/setup/seed_dim_date.sql`; user/repo dims and all facts run every DAG run.

## Docs

- `ARCHITECTURE_OVERVIEW.txt` — high-level diagram
- `github-pipeline-project-plan.md` — full practice plan (phases, Power BI notes)

## Power BI

Connect Power BI Desktop to the Snowflake `gold` schema. Report pages are described in the project plan; no `.pbix` is checked in.
