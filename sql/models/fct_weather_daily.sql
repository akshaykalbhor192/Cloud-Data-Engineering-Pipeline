-- Daily per-city aggregates built from the hourly fact.
DELETE FROM analytics.fct_weather_daily
WHERE date_key = CAST(TO_CHAR(CAST(%(ds)s AS DATE), 'YYYYMMDD') AS INTEGER);

INSERT INTO analytics.fct_weather_daily
    (city_id, date_key, min_temperature_c, max_temperature_c, avg_temperature_c,
     temperature_range_c, total_precipitation_mm, rainy_hours, avg_humidity_pct,
     max_wind_speed_kmh, avg_cloud_cover_pct, hours_observed)
SELECT h.city_id,
       h.date_key,
       MIN(h.temperature_c),
       MAX(h.temperature_c),
       ROUND(CAST(AVG(h.temperature_c) AS NUMERIC), 2),
       MAX(h.temperature_c) - MIN(h.temperature_c),
       ROUND(CAST(SUM(h.precipitation_mm) AS NUMERIC), 2),
       CAST(SUM(CASE WHEN h.precipitation_mm > 0 THEN 1 ELSE 0 END) AS SMALLINT),
       ROUND(CAST(AVG(h.relative_humidity_pct) AS NUMERIC), 2),
       MAX(h.wind_speed_kmh),
       ROUND(CAST(AVG(h.cloud_cover_pct) AS NUMERIC), 2),
       CAST(COUNT(*) AS SMALLINT)
FROM analytics.fct_weather_hourly h
WHERE h.date_key = CAST(TO_CHAR(CAST(%(ds)s AS DATE), 'YYYYMMDD') AS INTEGER)
GROUP BY h.city_id, h.date_key
