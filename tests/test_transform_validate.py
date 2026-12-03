from __future__ import annotations

from datetime import date

import pytest

from conftest import make_raw_doc
from pipeline import validate
from pipeline.extract import ARCHIVE_URL, FORECAST_URL, endpoint_for
from pipeline.transform import OUTPUT_COLUMNS, transform_documents


def test_valid_raw_document_passes(raw_doc):
    assert validate.validate_raw_document(raw_doc) == []


def test_raw_document_missing_hours_and_variable(raw_doc):
    raw_doc["payload"]["hourly"]["time"] = raw_doc["payload"]["hourly"]["time"][:23]
    del raw_doc["payload"]["hourly"]["cloud_cover"]
    failures = validate.validate_raw_document(raw_doc)
    assert any("expected 24 hourly rows" in f for f in failures)
    assert any("missing variable 'cloud_cover'" in f for f in failures)


def test_raw_document_timestamps_outside_partition(raw_doc):
    raw_doc["metadata"]["partition_date"] = "2026-10-29"
    assert any("outside partition" in f for f in validate.validate_raw_document(raw_doc))


def test_transform_shape_and_columns():
    df = transform_documents([make_raw_doc("London"), make_raw_doc("Tokyo")])
    assert list(df.columns) == OUTPUT_COLUMNS
    assert len(df) == 48
    assert set(df["observation_hour"]) == set(range(24))
    assert (df["observation_date"] == date(2026, 10, 30)).all()
    assert str(df["observed_at"].dt.tz) == "UTC"
    assert validate.validate_hourly_frame(df, expected_cities=2) == []


def test_transform_keeps_latest_ingestion_on_reextract():
    old = make_raw_doc("London", ingested_at="2026-10-31T01:00:00+00:00", temp_offset=0)
    new = make_raw_doc("London", ingested_at="2026-10-31T05:00:00+00:00", temp_offset=100)
    df = transform_documents([new, old])
    assert len(df) == 24
    assert df["temperature_c"].min() == pytest.approx(110.0)


def test_hourly_frame_range_and_null_checks():
    df = transform_documents([make_raw_doc()])
    df.loc[0, "relative_humidity_pct"] = 150
    df.loc[1, "temperature_c"] = None
    failures = validate.validate_hourly_frame(df, expected_cities=3)
    assert any("relative_humidity_pct" in f for f in failures)
    assert any("null values in required column 'temperature_c'" in f for f in failures)
    assert any("expected 3 cities" in f for f in failures)
    with pytest.raises(validate.ValidationError):
        validate.assert_valid(failures, "processed")


def test_empty_inputs():
    assert transform_documents([]).empty
    assert validate.validate_hourly_frame(transform_documents([])) == ["transformed dataset is empty"]


def test_endpoint_selection():
    today = date(2026, 11, 2)
    assert endpoint_for(date(2026, 11, 1), today) == FORECAST_URL
    assert endpoint_for(date(2026, 10, 1), today) == ARCHIVE_URL
