"""Data validation checks run between pipeline stages.

Each check returns a list of human-readable failures; an empty list means the
data passed. `assert_valid` turns failures into an exception so the Airflow
task fails loudly and downstream tasks don't run on bad data.
"""
from __future__ import annotations

import pandas as pd

from pipeline.config import HOURLY_VARIABLES

EXPECTED_HOURS_PER_DAY = 24

# Physically plausible bounds; anything outside is almost certainly bad data.
RANGES: dict[str, tuple[float, float]] = {
    "temperature_c": (-90.0, 60.0),
    "relative_humidity_pct": (0.0, 100.0),
    "precipitation_mm": (0.0, 500.0),
    "wind_speed_kmh": (0.0, 400.0),
    "cloud_cover_pct": (0.0, 100.0),
}


class ValidationError(Exception):
    pass


def validate_raw_document(doc: dict) -> list[str]:
    """Structural checks on one raw S3 document (envelope + API payload)."""
    failures: list[str] = []
    meta = doc.get("metadata") or {}
    city = meta.get("city", "<unknown>")
    for key in ("city", "partition_date", "latitude", "longitude", "ingested_at"):
        if key not in meta:
            failures.append(f"{city}: metadata missing '{key}'")

    hourly = (doc.get("payload") or {}).get("hourly")
    if not isinstance(hourly, dict):
        return failures + [f"{city}: payload has no 'hourly' block"]

    times = hourly.get("time") or []
    if len(times) != EXPECTED_HOURS_PER_DAY:
        failures.append(f"{city}: expected {EXPECTED_HOURS_PER_DAY} hourly rows, got {len(times)}")

    for var in HOURLY_VARIABLES:
        values = hourly.get(var)
        if values is None:
            failures.append(f"{city}: missing variable '{var}'")
        elif len(values) != len(times):
            failures.append(f"{city}: '{var}' has {len(values)} values for {len(times)} timestamps")

    partition = meta.get("partition_date")
    if partition and times and not all(str(t).startswith(partition) for t in times):
        failures.append(f"{city}: timestamps fall outside partition {partition}")
    return failures


def validate_hourly_frame(df: pd.DataFrame, expected_cities: int | None = None) -> list[str]:
    """Content checks on the transformed, tabular hourly dataset."""
    failures: list[str] = []
    if df.empty:
        return ["transformed dataset is empty"]

    dupes = df.duplicated(subset=["city", "observed_at"]).sum()
    if dupes:
        failures.append(f"{dupes} duplicate (city, observed_at) rows")

    for col in ("city", "observed_at", "temperature_c"):
        nulls = df[col].isna().sum()
        if nulls:
            failures.append(f"{nulls} null values in required column '{col}'")

    for col, (lo, hi) in RANGES.items():
        series = df[col].dropna()
        bad = ((series < lo) | (series > hi)).sum()
        if bad:
            failures.append(f"{bad} values in '{col}' outside [{lo}, {hi}]")

    if expected_cities is not None:
        got = df["city"].nunique()
        if got != expected_cities:
            failures.append(f"expected {expected_cities} cities, got {got}")
    return failures


def assert_valid(failures: list[str], stage: str) -> None:
    if failures:
        raise ValidationError(f"{stage} validation failed:\n  - " + "\n  - ".join(failures))
