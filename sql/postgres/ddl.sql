-- PostgreSQL warehouse schema (idempotent; run at the start of every load).

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS analytics;

-- Column order must match pipeline.transform.OUTPUT_COLUMNS.
CREATE TABLE IF NOT EXISTS staging.weather_hourly (
    city                  VARCHAR(100)     NOT NULL,
    country               VARCHAR(2),
    latitude              DOUBLE PRECISION NOT NULL,
    longitude             DOUBLE PRECISION NOT NULL,
    observed_at           TIMESTAMPTZ      NOT NULL,
    observation_date      DATE             NOT NULL,
    observation_hour      SMALLINT         NOT NULL,
    temperature_c         DOUBLE PRECISION,
    relative_humidity_pct DOUBLE PRECISION,
    precipitation_mm      DOUBLE PRECISION,
    wind_speed_kmh        DOUBLE PRECISION,
    cloud_cover_pct       DOUBLE PRECISION,
    ingested_at           TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_stg_weather_hourly_date ON staging.weather_hourly (observation_date);

CREATE TABLE IF NOT EXISTS analytics.dim_city (
    city_id   SERIAL PRIMARY KEY,
    city      VARCHAR(100)     NOT NULL UNIQUE,
    country   VARCHAR(2),
    latitude  DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    hemisphere VARCHAR(5)      NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.dim_date (
    date_key    INTEGER PRIMARY KEY,   -- YYYYMMDD
    full_date   DATE     NOT NULL UNIQUE,
    year        SMALLINT NOT NULL,
    quarter     SMALLINT NOT NULL,
    month       SMALLINT NOT NULL,
    month_name  VARCHAR(9) NOT NULL,
    day         SMALLINT NOT NULL,
    day_of_week SMALLINT NOT NULL,     -- 0 = Sunday
    is_weekend  BOOLEAN  NOT NULL
);

CREATE TABLE IF NOT EXISTS analytics.fct_weather_hourly (
    city_id               INTEGER     NOT NULL REFERENCES analytics.dim_city (city_id),
    date_key              INTEGER     NOT NULL REFERENCES analytics.dim_date (date_key),
    observed_at           TIMESTAMPTZ NOT NULL,
    observation_hour      SMALLINT    NOT NULL,
    temperature_c         DOUBLE PRECISION,
    relative_humidity_pct DOUBLE PRECISION,
    precipitation_mm      DOUBLE PRECISION,
    wind_speed_kmh        DOUBLE PRECISION,
    cloud_cover_pct       DOUBLE PRECISION,
    PRIMARY KEY (city_id, observed_at)
);

CREATE TABLE IF NOT EXISTS analytics.fct_weather_daily (
    city_id                INTEGER NOT NULL REFERENCES analytics.dim_city (city_id),
    date_key               INTEGER NOT NULL REFERENCES analytics.dim_date (date_key),
    min_temperature_c      DOUBLE PRECISION,
    max_temperature_c      DOUBLE PRECISION,
    avg_temperature_c      DOUBLE PRECISION,
    temperature_range_c    DOUBLE PRECISION,
    total_precipitation_mm DOUBLE PRECISION,
    rainy_hours            SMALLINT,
    avg_humidity_pct       DOUBLE PRECISION,
    max_wind_speed_kmh     DOUBLE PRECISION,
    avg_cloud_cover_pct    DOUBLE PRECISION,
    hours_observed         SMALLINT,
    PRIMARY KEY (city_id, date_key)
)
