"""Extract hourly weather observations from the Open-Meteo API (free, no key).

One raw JSON document per city per day is written to S3 untouched, wrapped in
a small envelope with ingestion metadata so downstream steps can trace lineage.
"""
from __future__ import annotations

import logging
import time
from datetime import date, datetime, timedelta, timezone

import requests

from pipeline import s3_io
from pipeline.config import HOURLY_VARIABLES, City, Settings

log = logging.getLogger(__name__)

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
# The archive (ERA5) lags real time by a few days; recent days come from the
# forecast endpoint, which also serves the recent past.
ARCHIVE_LAG_DAYS = 7


def endpoint_for(day: date, today: date | None = None) -> str:
    today = today or datetime.now(timezone.utc).date()
    return ARCHIVE_URL if (today - day) > timedelta(days=ARCHIVE_LAG_DAYS) else FORECAST_URL


def fetch_city_day(city: City, ds: str, session: requests.Session | None = None, retries: int = 3) -> dict:
    """Call Open-Meteo for one city and one UTC day, with simple retry/backoff."""
    session = session or requests.Session()
    params = {
        "latitude": city.latitude,
        "longitude": city.longitude,
        "start_date": ds,
        "end_date": ds,
        "hourly": ",".join(HOURLY_VARIABLES),
        "timezone": "UTC",
    }
    url = endpoint_for(date.fromisoformat(ds))
    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, params=params, timeout=30)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt == retries:
                raise
            wait = 2**attempt
            log.warning("Open-Meteo request for %s failed (%s); retrying in %ss", city.name, exc, wait)
            time.sleep(wait)
    raise RuntimeError("unreachable")


def build_envelope(city: City, ds: str, payload: dict, source_url: str) -> dict:
    return {
        "metadata": {
            "city": city.name,
            "country": city.country,
            "latitude": city.latitude,
            "longitude": city.longitude,
            "partition_date": ds,
            "source": source_url,
            "ingested_at": datetime.now(timezone.utc).isoformat(),
        },
        "payload": payload,
    }


def extract_to_s3(settings: Settings, ds: str) -> list[str]:
    """Extract every configured city for `ds` and land the raw JSON in S3."""
    s3_io.ensure_bucket(settings)
    uris: list[str] = []
    with requests.Session() as session:
        for city in settings.cities:
            payload = fetch_city_day(city, ds, session=session)
            envelope = build_envelope(city, ds, payload, endpoint_for(date.fromisoformat(ds)))
            uri = s3_io.put_json(settings, s3_io.raw_key(settings, ds, city.name), envelope)
            log.info("Landed %s", uri)
            uris.append(uri)
    return uris
