"""Central configuration, read from environment variables.

Every setting has a local-friendly default so the pipeline runs against the
docker-compose stack (LocalStack S3 + Postgres) with zero AWS setup. Flip
USE_GLUE / LOAD_REDSHIFT on and point the AWS_* / REDSHIFT_* vars at real
resources to run the cloud path.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _bool(name: str, default: bool = False) -> bool:
    return os.getenv(name, str(default)).strip().lower() in {"1", "true", "yes", "y"}


@dataclass(frozen=True)
class City:
    name: str
    country: str
    latitude: float
    longitude: float


DEFAULT_CITIES: tuple[City, ...] = (
    City("London", "GB", 51.5072, -0.1276),
    City("New York", "US", 40.7128, -74.0060),
    City("Mumbai", "IN", 19.0760, 72.8777),
    City("Tokyo", "JP", 35.6762, 139.6503),
    City("Sydney", "AU", -33.8688, 151.2093),
    City("Berlin", "DE", 52.5200, 13.4050),
)

HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "cloud_cover",
)


@dataclass(frozen=True)
class Settings:
    # S3
    s3_bucket: str = field(default_factory=lambda: os.getenv("S3_BUCKET", "weather-data-lake"))
    s3_endpoint_url: str | None = field(default_factory=lambda: os.getenv("S3_ENDPOINT_URL") or None)
    aws_region: str = field(default_factory=lambda: os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
    raw_prefix: str = "raw/weather"
    processed_prefix: str = "processed/weather_hourly"

    # Postgres (local warehouse)
    pg_dsn: str = field(
        default_factory=lambda: os.getenv(
            "WAREHOUSE_PG_DSN", "postgresql://warehouse:warehouse@localhost:5433/warehouse"
        )
    )

    # Glue
    use_glue: bool = field(default_factory=lambda: _bool("USE_GLUE"))
    glue_job_name: str = field(default_factory=lambda: os.getenv("GLUE_JOB_NAME", "weather-transform"))

    # Redshift
    load_redshift: bool = field(default_factory=lambda: _bool("LOAD_REDSHIFT"))
    redshift_dsn: str | None = field(default_factory=lambda: os.getenv("REDSHIFT_DSN") or None)
    redshift_iam_role_arn: str | None = field(default_factory=lambda: os.getenv("REDSHIFT_IAM_ROLE_ARN") or None)

    cities: tuple[City, ...] = DEFAULT_CITIES


def get_settings() -> Settings:
    return Settings()
