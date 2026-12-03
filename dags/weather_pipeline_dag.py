"""Daily weather ELT pipeline.

    extract_to_s3 -> validate_raw -> transform (pandas | Glue) -> validate_processed
        -> load_postgres -> quality_checks_postgres
        -> redshift_enabled? -> load_redshift -> quality_checks_redshift

Each run processes the UTC day of its data interval (`ds`), so backfills are just
`airflow dags backfill weather_pipeline -s 2026-10-01 -e 2026-10-31`.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow.decorators import dag, task

from pipeline import extract, s3_io, transform, validate, warehouse
from pipeline.config import get_settings

log = logging.getLogger(__name__)

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


@dag(
    dag_id="weather_pipeline",
    description="Open-Meteo -> S3 -> Glue/pandas -> PostgreSQL & Redshift",
    schedule="@daily",
    start_date=datetime(2026, 10, 1),
    catchup=False,
    max_active_runs=3,
    default_args=default_args,
    tags=["weather", "s3", "glue", "redshift", "postgres"],
)
def weather_pipeline():
    @task
    def extract_to_s3(ds: str | None = None) -> list[str]:
        return extract.extract_to_s3(get_settings(), ds)

    @task
    def validate_raw(uris: list[str], ds: str | None = None) -> int:
        settings = get_settings()
        keys = s3_io.list_keys(settings, s3_io.raw_partition_prefix(settings, ds))
        failures: list[str] = []
        if len(keys) != len(settings.cities):
            failures.append(f"expected {len(settings.cities)} raw files, found {len(keys)}")
        for key in keys:
            failures.extend(validate.validate_raw_document(s3_io.get_json(settings, key)))
        validate.assert_valid(failures, "raw")
        log.info("Raw partition %s passed validation (%d files)", ds, len(keys))
        return len(keys)

    @task
    def transform_partition(_: int, ds: str | None = None) -> str:
        settings = get_settings()
        prefix = s3_io.processed_partition_prefix(settings, ds)
        s3_io.delete_prefix(settings, prefix)  # rewrite the partition cleanly on re-runs
        if settings.use_glue:
            from pipeline.glue_runner import run_glue_job

            run_glue_job(settings, ds)
        else:
            raw_keys = s3_io.list_keys(settings, s3_io.raw_partition_prefix(settings, ds))
            docs = [s3_io.get_json(settings, k) for k in raw_keys]
            s3_io.put_parquet(settings, s3_io.processed_key(settings, ds), transform.transform_documents(docs))
        return f"s3://{settings.s3_bucket}/{prefix}"

    @task
    def validate_processed(uri: str, ds: str | None = None) -> str:
        settings = get_settings()
        df = s3_io.read_parquet_partition(settings, ds)
        validate.assert_valid(validate.validate_hourly_frame(df, expected_cities=len(settings.cities)), "processed")
        log.info("Processed partition %s passed validation (%d rows)", uri, len(df))
        return uri

    @task
    def load_postgres(_: str, ds: str | None = None) -> int:
        return warehouse.load_postgres(get_settings(), ds)

    @task
    def quality_checks_postgres(_: int, ds: str | None = None) -> None:
        validate.assert_valid(warehouse.run_quality_checks(get_settings().pg_dsn, ds), "postgres analytics")

    @task.short_circuit
    def redshift_enabled(_: str) -> bool:
        enabled = get_settings().load_redshift
        if not enabled:
            log.info("LOAD_REDSHIFT is off; skipping Redshift branch")
        return enabled

    @task
    def load_redshift(ds: str | None = None) -> None:
        warehouse.load_redshift(get_settings(), ds)

    @task
    def quality_checks_redshift(ds: str | None = None) -> None:
        validate.assert_valid(warehouse.run_quality_checks(get_settings().redshift_dsn, ds), "redshift analytics")

    uris = extract_to_s3()
    processed = validate_processed(transform_partition(validate_raw(uris)))
    quality_checks_postgres(load_postgres(processed))
    redshift_enabled(processed) >> load_redshift() >> quality_checks_redshift()


weather_pipeline()
