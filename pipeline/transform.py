"""Flatten raw Open-Meteo documents into a tidy hourly table.

This is the local (pandas) implementation. `glue/weather_transform_job.py`
does the same transformation in PySpark for the AWS Glue path; both write the
same Parquet schema so the load steps don't care which one ran.
"""
from __future__ import annotations

import pandas as pd

COLUMN_MAP = {
    "temperature_2m": "temperature_c",
    "relative_humidity_2m": "relative_humidity_pct",
    "precipitation": "precipitation_mm",
    "wind_speed_10m": "wind_speed_kmh",
    "cloud_cover": "cloud_cover_pct",
}

OUTPUT_COLUMNS = [
    "city",
    "country",
    "latitude",
    "longitude",
    "observed_at",
    "observation_date",
    "observation_hour",
    *COLUMN_MAP.values(),
    "ingested_at",
]


def document_to_frame(doc: dict) -> pd.DataFrame:
    meta = doc["metadata"]
    hourly = doc["payload"]["hourly"]
    df = pd.DataFrame({"observed_at": pd.to_datetime(hourly["time"], utc=True)})
    for src, dst in COLUMN_MAP.items():
        df[dst] = pd.to_numeric(pd.Series(hourly.get(src, [None] * len(df))), errors="coerce")
    df["city"] = meta["city"]
    df["country"] = meta.get("country")
    df["latitude"] = float(meta["latitude"])
    df["longitude"] = float(meta["longitude"])
    df["ingested_at"] = pd.to_datetime(meta["ingested_at"], utc=True)
    return df


def transform_documents(docs: list[dict]) -> pd.DataFrame:
    if not docs:
        return pd.DataFrame(columns=OUTPUT_COLUMNS)
    df = pd.concat([document_to_frame(d) for d in docs], ignore_index=True)
    df["observation_date"] = df["observed_at"].dt.date
    df["observation_hour"] = df["observed_at"].dt.hour.astype("int16")
    # If a day was re-extracted, keep the most recently ingested reading.
    df = (
        df.sort_values("ingested_at")
        .drop_duplicates(subset=["city", "observed_at"], keep="last")
        .sort_values(["city", "observed_at"])
        .reset_index(drop=True)
    )
    return df[OUTPUT_COLUMNS]
