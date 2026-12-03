from __future__ import annotations

import os

import pytest

boto3 = pytest.importorskip("boto3")
moto = pytest.importorskip("moto")

from conftest import make_raw_doc  # noqa: E402
from pipeline import s3_io  # noqa: E402
from pipeline.config import Settings  # noqa: E402
from pipeline.transform import transform_documents  # noqa: E402


@pytest.fixture
def settings(monkeypatch):
    for k, v in {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("S3_ENDPOINT_URL", raising=False)
    with moto.mock_aws():
        s = Settings(s3_bucket="test-lake", s3_endpoint_url=None)
        s3_io.ensure_bucket(s)
        yield s


def test_raw_roundtrip_and_partition_layout(settings):
    ds = "2026-10-30"
    for city in ("London", "New York"):
        s3_io.put_json(settings, s3_io.raw_key(settings, ds, city), make_raw_doc(city, ds))
    keys = s3_io.list_keys(settings, s3_io.raw_partition_prefix(settings, ds))
    assert keys == [
        "raw/weather/dt=2026-10-30/city=london.json",
        "raw/weather/dt=2026-10-30/city=new_york.json",
    ]
    assert s3_io.get_json(settings, keys[0])["metadata"]["city"] == "London"


def test_parquet_partition_roundtrip_and_rewrite(settings):
    ds = "2026-10-30"
    df = transform_documents([make_raw_doc("London", ds), make_raw_doc("Tokyo", ds)])
    s3_io.put_parquet(settings, s3_io.processed_key(settings, ds), df)
    # A stray Spark marker file must be ignored by the reader.
    s3_io.s3_client(settings).put_object(
        Bucket=settings.s3_bucket, Key=s3_io.processed_partition_prefix(settings, ds) + "_SUCCESS", Body=b""
    )
    back = s3_io.read_parquet_partition(settings, ds)
    assert len(back) == 48
    assert list(back.columns) == list(df.columns)

    s3_io.delete_prefix(settings, s3_io.processed_partition_prefix(settings, ds))
    assert s3_io.list_keys(settings, s3_io.processed_partition_prefix(settings, ds)) == []
    with pytest.raises(FileNotFoundError):
        s3_io.read_parquet_partition(settings, ds)


def test_ensure_bucket_is_idempotent(settings):
    s3_io.ensure_bucket(settings)
    names = [b["Name"] for b in s3_io.s3_client(settings).list_buckets()["Buckets"]]
    assert names.count("test-lake") == 1
    assert os.environ["AWS_DEFAULT_REGION"] == "us-east-1"
