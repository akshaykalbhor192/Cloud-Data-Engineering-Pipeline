-- Add any city seen in staging for this partition that isn't in the dimension yet.
-- Portable between PostgreSQL and Redshift; %(ds)s is bound by pipeline.warehouse.
INSERT INTO analytics.dim_city (city, country, latitude, longitude, hemisphere)
SELECT s.city,
       MAX(s.country),
       MAX(s.latitude),
       MAX(s.longitude),
       CASE WHEN MAX(s.latitude) >= 0 THEN 'North' ELSE 'South' END
FROM staging.weather_hourly s
WHERE s.observation_date = CAST(%(ds)s AS DATE)
  AND NOT EXISTS (SELECT 1 FROM analytics.dim_city c WHERE c.city = s.city)
GROUP BY s.city
