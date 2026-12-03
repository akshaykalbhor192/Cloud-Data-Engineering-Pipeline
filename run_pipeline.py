"""Run the pipeline for one date without Airflow (handy for debugging).

    python run_pipeline.py 2026-10-30
    python run_pipeline.py 2026-10-30 --skip-extract   # reuse raw data already in S3
"""
from __future__ import annotations

import argparse
import logging
from datetime import date, timedelta

from pipeline import extract, s3_io, transform, validate, warehouse
from pipeline.config import get_settings


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("ds", nargs="?", default=str(date.today() - timedelta(days=1)), help="YYYY-MM-DD")
    parser.add_argument("--skip-extract", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    settings = get_settings()
    ds = args.ds
    if not args.skip_extract:
        extract.extract_to_s3(settings, ds)

    raw_keys = s3_io.list_keys(settings, s3_io.raw_partition_prefix(settings, ds))
    docs = [s3_io.get_json(settings, k) for k in raw_keys]
    validate.assert_valid([f for d in docs for f in validate.validate_raw_document(d)], "raw")

    df = transform.transform_documents(docs)
    validate.assert_valid(validate.validate_hourly_frame(df, expected_cities=len(settings.cities)), "processed")
    s3_io.delete_prefix(settings, s3_io.processed_partition_prefix(settings, ds))
    s3_io.put_parquet(settings, s3_io.processed_key(settings, ds), df)

    warehouse.load_postgres(settings, ds)
    validate.assert_valid(warehouse.run_quality_checks(settings.pg_dsn, ds), "postgres analytics")
    if settings.load_redshift:
        warehouse.load_redshift(settings, ds)
        validate.assert_valid(warehouse.run_quality_checks(settings.redshift_dsn, ds), "redshift analytics")
    logging.info("Pipeline finished for %s", ds)


if __name__ == "__main__":
    main()
