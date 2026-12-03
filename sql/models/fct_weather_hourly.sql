-- Rebuild the hourly fact for one partition date (delete + insert = idempotent).
DELETE FROM analytics.fct_weather_hourly
WHERE date_key = CAST(TO_CHAR(CAST(%(ds)s AS DATE), 'YYYYMMDD') AS INTEGER);

INSERT INTO analytics.fct_weather_hourly
    (city_id, date_key, observed_at, observation_hour, temperature_c,
     relative_humidity_pct, precipitation_mm, wind_speed_kmh, cloud_cover_pct)
SELECT c.city_id,
       d.date_key,
       s.observed_at,
       s.observation_hour,
       s.temperature_c,
       s.relative_humidity_pct,
       s.precipitation_mm,
       s.wind_speed_kmh,
       s.cloud_cover_pct
FROM staging.weather_hourly s
JOIN analytics.dim_city c ON c.city = s.city
JOIN analytics.dim_date d ON d.full_date = s.observation_date
WHERE s.observation_date = CAST(%(ds)s AS DATE)
