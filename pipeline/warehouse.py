"""Load processed data into PostgreSQL / Amazon Redshift and build analytics tables.

Both warehouses share the same dimensional model and the same model SQL in
`sql/models/`. Only the DDL and the staging load differ:

* PostgreSQL: rows are bulk-inserted from the processed Parquet via psycopg2.
* Redshift:   rows are loaded straight from S3 with `COPY ... FORMAT AS PARQUET`.

Every step is scoped to one partition date and uses delete-then-insert, so
re-running a DAG run (or backfilling) is idempotent.
"""
from __future__ import annotations

import logging
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

from pipeline import s3_io
from pipeline.config import Settings
from pipeline.transform import OUTPUT_COLUMNS

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).resolve().parents[1] / "sql"
MODEL_FILES = ("dim_city.sql", "dim_date.sql", "fct_weather_hourly.sql", "fct_weather_daily.sql")


def _read_sql(*parts: str) -> str:
    return (SQL_DIR.joinpath(*parts)).read_text(encoding="utf-8")


def _split_statements(sql: str) -> list[str]:
    # Our SQL files contain no semicolons inside literals, so a naive split is safe.
    return [s.strip() for s in sql.split(";") if s.strip()]


def _run_models(cur, ds: str) -> None:
    for name in MODEL_FILES:
        for stmt in _split_statements(_read_sql("models", name)):
            cur.execute(stmt, {"ds": ds})
        log.info("Built model %s for %s", name, ds)


# --------------------------------------------------------------------- Postgres
def load_postgres(settings: Settings, ds: str, df: pd.DataFrame | None = None) -> int:
    if df is None:
        df = s3_io.read_parquet_partition(settings, ds)
    df = df[OUTPUT_COLUMNS]
    # astype(object) turns numpy scalars into plain Python values psycopg2 can adapt.
    rows = [tuple(None if pd.isna(v) else v for v in r) for r in df.astype(object).itertuples(index=False, name=None)]

    with psycopg2.connect(settings.pg_dsn) as conn, conn.cursor() as cur:
        for stmt in _split_statements(_read_sql("postgres", "ddl.sql")):
            cur.execute(stmt)
        cur.execute("DELETE FROM staging.weather_hourly WHERE observation_date = %(ds)s", {"ds": ds})
        execute_values(
            cur,
            f"INSERT INTO staging.weather_hourly ({', '.join(OUTPUT_COLUMNS)}) VALUES %s",
            rows,
            page_size=1000,
        )
        _run_models(cur, ds)
    log.info("Loaded %d rows into Postgres for %s", len(rows), ds)
    return len(rows)


# --------------------------------------------------------------------- Redshift
def load_redshift(settings: Settings, ds: str) -> None:
    if not settings.redshift_dsn or not settings.redshift_iam_role_arn:
        raise ValueError("REDSHIFT_DSN and REDSHIFT_IAM_ROLE_ARN must be set when LOAD_REDSHIFT=true")

    s3_uri = f"s3://{settings.s3_bucket}/{s3_io.processed_partition_prefix(settings, ds)}"
    # Parquet COPY maps columns by position, so sql/redshift/ddl.sql must keep
    # staging.weather_hourly in the same order as transform.OUTPUT_COLUMNS.
    copy_sql = (
        "COPY staging.weather_hourly "
        f"FROM '{s3_uri}' IAM_ROLE '{settings.redshift_iam_role_arn}' FORMAT AS PARQUET"
    )
    with psycopg2.connect(settings.redshift_dsn) as conn, conn.cursor() as cur:
        for stmt in _split_statements(_read_sql("redshift", "ddl.sql")):
            cur.execute(stmt)
        cur.execute("DELETE FROM staging.weather_hourly WHERE observation_date = %(ds)s", {"ds": ds})
        cur.execute(copy_sql)
        _run_models(cur, ds)
    log.info("Loaded %s into Redshift", s3_uri)


# ------------------------------------------------------------- quality checks
QUALITY_CHECKS: dict[str, str] = {
    "hourly fact has rows for the day": """
        SELECT COUNT(*) > 0 FROM analytics.fct_weather_hourly f
        JOIN analytics.dim_date d ON d.date_key = f.date_key
        WHERE d.full_date = %(ds)s
    """,
    "daily fact has one row per city": """
        SELECT COUNT(*) = COUNT(DISTINCT f.city_id) AND COUNT(*) > 0
        FROM analytics.fct_weather_daily f
        JOIN analytics.dim_date d ON d.date_key = f.date_key
        WHERE d.full_date = %(ds)s
    """,
    "daily min <= avg <= max temperature": """
        SELECT COUNT(*) = 0 FROM analytics.fct_weather_daily f
        JOIN analytics.dim_date d ON d.date_key = f.date_key
        WHERE d.full_date = %(ds)s
          AND NOT (f.min_temperature_c <= f.avg_temperature_c AND f.avg_temperature_c <= f.max_temperature_c)
    """,
    "no orphan city keys": """
        SELECT COUNT(*) = 0 FROM analytics.fct_weather_hourly f
        LEFT JOIN analytics.dim_city c ON c.city_id = f.city_id
        WHERE c.city_id IS NULL
    """,
}


def run_quality_checks(dsn: str, ds: str) -> list[str]:
    failures: list[str] = []
    with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
        for name, sql in QUALITY_CHECKS.items():
            cur.execute(sql, {"ds": ds})
            if not cur.fetchone()[0]:
                failures.append(name)
    return failures
