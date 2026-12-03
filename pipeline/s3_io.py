"""Thin wrapper around boto3 for the data-lake layout used by the pipeline.

Layout (Hive-style partitions so Glue / Athena / Redshift Spectrum can read it):

    s3://<bucket>/raw/weather/dt=YYYY-MM-DD/city=<slug>.json
    s3://<bucket>/processed/weather_hourly/dt=YYYY-MM-DD/part-0000.parquet
"""
from __future__ import annotations

import io
import json
from typing import Any

import boto3
import pandas as pd

from pipeline.config import Settings


def slugify(name: str) -> str:
    return name.lower().replace(" ", "_")


def s3_client(settings: Settings):
    return boto3.client("s3", endpoint_url=settings.s3_endpoint_url, region_name=settings.aws_region)


def ensure_bucket(settings: Settings) -> None:
    client = s3_client(settings)
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if settings.s3_bucket in existing:
        return
    kwargs: dict[str, Any] = {"Bucket": settings.s3_bucket}
    if settings.aws_region != "us-east-1":
        kwargs["CreateBucketConfiguration"] = {"LocationConstraint": settings.aws_region}
    client.create_bucket(**kwargs)


def raw_key(settings: Settings, ds: str, city: str) -> str:
    return f"{settings.raw_prefix}/dt={ds}/city={slugify(city)}.json"


def raw_partition_prefix(settings: Settings, ds: str) -> str:
    return f"{settings.raw_prefix}/dt={ds}/"


def processed_partition_prefix(settings: Settings, ds: str) -> str:
    return f"{settings.processed_prefix}/dt={ds}/"


def processed_key(settings: Settings, ds: str) -> str:
    return processed_partition_prefix(settings, ds) + "part-0000.parquet"


def put_json(settings: Settings, key: str, payload: dict) -> str:
    s3_client(settings).put_object(
        Bucket=settings.s3_bucket,
        Key=key,
        Body=json.dumps(payload).encode("utf-8"),
        ContentType="application/json",
    )
    return f"s3://{settings.s3_bucket}/{key}"


def list_keys(settings: Settings, prefix: str) -> list[str]:
    client = s3_client(settings)
    keys: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=settings.s3_bucket, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return sorted(keys)


def get_json(settings: Settings, key: str) -> dict:
    body = s3_client(settings).get_object(Bucket=settings.s3_bucket, Key=key)["Body"].read()
    return json.loads(body)


def put_parquet(settings: Settings, key: str, df: pd.DataFrame) -> str:
    buf = io.BytesIO()
    # Microsecond timestamps: Redshift COPY can't read nanosecond Parquet timestamps.
    df.to_parquet(buf, index=False, engine="pyarrow", coerce_timestamps="us", allow_truncated_timestamps=True)
    s3_client(settings).put_object(Bucket=settings.s3_bucket, Key=key, Body=buf.getvalue())
    return f"s3://{settings.s3_bucket}/{key}"


def get_parquet(settings: Settings, key: str) -> pd.DataFrame:
    body = s3_client(settings).get_object(Bucket=settings.s3_bucket, Key=key)["Body"].read()
    return pd.read_parquet(io.BytesIO(body), engine="pyarrow")


def delete_prefix(settings: Settings, prefix: str) -> None:
    """Remove every object under a prefix so a partition can be rewritten idempotently."""
    client = s3_client(settings)
    keys = list_keys(settings, prefix)
    for i in range(0, len(keys), 1000):
        client.delete_objects(
            Bucket=settings.s3_bucket,
            Delete={"Objects": [{"Key": k} for k in keys[i : i + 1000]]},
        )


def read_parquet_partition(settings: Settings, ds: str) -> pd.DataFrame:
    """Read every Parquet file in a processed partition (pandas writes one, Glue/Spark may write many)."""
    keys = [k for k in list_keys(settings, processed_partition_prefix(settings, ds)) if k.endswith(".parquet")]
    if not keys:
        raise FileNotFoundError(f"no parquet files under {processed_partition_prefix(settings, ds)}")
    return pd.concat([get_parquet(settings, k) for k in keys], ignore_index=True)
