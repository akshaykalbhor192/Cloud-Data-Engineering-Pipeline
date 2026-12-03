from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline.config import HOURLY_VARIABLES  # noqa: E402


def make_raw_doc(city: str = "London", ds: str = "2026-10-30", ingested_at: str = "2026-10-31T01:00:00+00:00",
                 temp_offset: float = 0.0) -> dict:
    times = [f"{ds}T{h:02d}:00" for h in range(24)]
    hourly = {"time": times}
    for var in HOURLY_VARIABLES:
        hourly[var] = [float(h) for h in range(24)]
    hourly["temperature_2m"] = [10.0 + h * 0.5 + temp_offset for h in range(24)]
    hourly["precipitation"] = [0.0] * 20 + [1.2, 0.4, 0.0, 0.0]
    return {
        "metadata": {
            "city": city,
            "country": "GB",
            "latitude": 51.5,
            "longitude": -0.12,
            "partition_date": ds,
            "source": "https://api.open-meteo.com/v1/forecast",
            "ingested_at": ingested_at,
        },
        "payload": {"hourly": hourly},
    }


@pytest.fixture
def raw_doc() -> dict:
    return make_raw_doc()
