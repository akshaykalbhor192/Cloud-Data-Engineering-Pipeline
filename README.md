# Cloud Data Engineering Pipeline

An end-to-end, daily ELT pipeline that pulls hourly weather data for six world cities from the
[Open-Meteo API](https://open-meteo.com/), lands the raw JSON in **AWS S3**, transforms it with
**pandas or AWS Glue (PySpark)**, and models it into a star schema in **PostgreSQL** and
**Amazon Redshift**. **Apache Airflow** orchestrates the whole thing, with validation gates between
every stage.

**Stack:** Python · Apache Airflow · AWS S3 · AWS Glue · Amazon Redshift · PostgreSQL · Docker · Terraform

```mermaid
flowchart LR
    API[Open-Meteo API] -->|Python extract| RAW[(S3 raw/<br/>JSON, dt= partitions)]
    RAW --> V1{validate_raw}
    V1 -->|pandas or Glue| PROC[(S3 processed/<br/>Parquet)]
    PROC --> V2{validate_processed}
    V2 --> PG[(PostgreSQL<br/>staging → analytics)]
    V2 -->|COPY FORMAT PARQUET| RS[(Redshift<br/>staging → analytics)]
    PG --> Q1{quality checks}
    RS --> Q2{quality checks}
```

## What it does

| Stage | Where | Details |
|---|---|---|
| **Extract** | [pipeline/extract.py](pipeline/extract.py) | Calls Open-Meteo per city for the run's date (forecast endpoint for recent days, ERA5 archive for older ones), retries with backoff, wraps each response in a lineage envelope (`ingested_at`, source URL, coordinates) and writes it to `s3://<bucket>/raw/weather/dt=YYYY-MM-DD/city=<slug>.json`. |
| **Validate raw** | [pipeline/validate.py](pipeline/validate.py) | File count per partition, required metadata, 24 hourly rows, every variable present with matching array length, timestamps inside the partition. |
| **Transform** | [pipeline/transform.py](pipeline/transform.py) / [glue/weather_transform_job.py](glue/weather_transform_job.py) | Flattens the parallel hourly arrays into a tidy table, renames to unit-suffixed columns, de-duplicates re-extracted days (latest ingestion wins), writes Parquet to `processed/weather_hourly/dt=YYYY-MM-DD/`. Runs in pandas locally or as a Glue Spark job when `USE_GLUE=true`; both emit the identical schema. |
| **Validate processed** | [pipeline/validate.py](pipeline/validate.py) | Non-empty, no duplicate `(city, observed_at)`, no nulls in keys, physical range checks (humidity 0–100 %, temperature −90–60 °C, …), expected city count. |
| **Load + model** | [pipeline/warehouse.py](pipeline/warehouse.py), [sql/](sql/) | PostgreSQL: bulk insert into `staging`. Redshift: `COPY … FORMAT AS PARQUET` straight from S3. Then the same model SQL builds the analytics layer in both. |
| **Quality checks** | [pipeline/warehouse.py](pipeline/warehouse.py) | Rows exist for the day, one daily row per city, `min ≤ avg ≤ max`, no orphan foreign keys. |

Every step is scoped to a single partition date and is idempotent (S3 partitions are rewritten,
warehouse tables use delete-then-insert), so re-runs and `airflow dags backfill` are safe.

## Data model

```
staging.weather_hourly            raw-typed rows, one per city per hour
analytics.dim_city                city_id, city, country, lat/lon, hemisphere
analytics.dim_date                date_key (YYYYMMDD), year, quarter, month, weekday, is_weekend
analytics.fct_weather_hourly      city × hour: temperature, humidity, precipitation, wind, cloud cover
analytics.fct_weather_daily       city × day: min/max/avg temp, range, total rain, rainy hours, max wind …
```

The Redshift DDL ([sql/redshift/ddl.sql](sql/redshift/ddl.sql)) adds `DISTKEY(city_id)` on the facts,
`DISTSTYLE ALL` on the small dimensions and compound sort keys on `(date_key, city_id)`.
Example analytics (hottest/coldest city per day, 7-day rolling averages, weekend vs weekday
rainfall, warmest hour per city) are in [sql/analysis/example_queries.sql](sql/analysis/example_queries.sql).

## Airflow DAG

[dags/weather_pipeline_dag.py](dags/weather_pipeline_dag.py) — `weather_pipeline`, `@daily`, TaskFlow API:

```
extract_to_s3 → validate_raw → transform_partition → validate_processed ─┬→ load_postgres → quality_checks_postgres
                                                                          └→ redshift_enabled? → load_redshift → quality_checks_redshift
```

Retries with exponential backoff; the Redshift branch is skipped via a short-circuit when
`LOAD_REDSHIFT=false`.

## Run it locally (no AWS account needed)

Requires Docker Desktop. LocalStack stands in for S3; a Postgres container is the warehouse.

```bash
cp .env.example .env
```

```bash
docker compose up -d --build
```

Open http://localhost:8080 (login `admin` / `admin`), unpause `weather_pipeline`, and trigger it.
Then query the warehouse:

```bash
docker compose exec warehouse-db psql -U warehouse -c "SELECT * FROM analytics.fct_weather_daily LIMIT 10;"
```

Backfill a month:

```bash
docker compose exec airflow-scheduler airflow dags backfill weather_pipeline -s 2026-10-01 -e 2026-10-31
```

You can also run one date without Airflow (with LocalStack + warehouse-db running, and
`S3_ENDPOINT_URL=http://localhost:4566`, `WAREHOUSE_PG_DSN=postgresql://warehouse:warehouse@localhost:5433/warehouse`):

```bash
python run_pipeline.py 2026-10-30
```

## Run it on AWS

1. Deploy S3, the Glue job and Redshift Serverless:
   ```bash
   cd infra/terraform && terraform init && terraform apply -var="redshift_admin_password=<choose one>"
   ```
2. In `.env`: remove `S3_ENDPOINT_URL`, set real AWS credentials, `S3_BUCKET` from the Terraform
   output, `USE_GLUE=true`, `LOAD_REDSHIFT=true`, `REDSHIFT_DSN` (using the `redshift_endpoint`
   output, port 5439, database `dev`) and `REDSHIFT_IAM_ROLE_ARN`.
3. Restart Airflow: `docker compose up -d`.

> Redshift Serverless bills per RPU-hour while queries run, and Glue bills per DPU-minute.
> Run `terraform destroy` when you're done.

## Tests

```bash
pip install -r requirements.txt
```

```bash
pytest -q
```

Unit tests cover raw and processed validation, the transform (shape, types, UTC handling,
re-extract de-duplication) and the S3 layer against a mocked S3 (moto).

## Project layout

```
dags/                 Airflow DAG
pipeline/             extract, s3_io, validate, transform, warehouse, glue_runner, config
glue/                 PySpark job for AWS Glue
sql/postgres|redshift DDL per warehouse
sql/models/           shared model SQL (dims + facts)
sql/analysis/         example analytics queries
infra/terraform/      S3, Glue, IAM, Redshift Serverless
tests/                pytest suite
run_pipeline.py       run one date without Airflow
```
