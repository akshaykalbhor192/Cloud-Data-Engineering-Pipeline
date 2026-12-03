-- Example analytics queries against the warehouse (work on PostgreSQL and Redshift).

-- 1. Hottest and coldest city per day
SELECT d.full_date,
       MAX(CASE WHEN r_hot  = 1 THEN c.city END) AS hottest_city,
       MAX(CASE WHEN r_cold = 1 THEN c.city END) AS coldest_city
FROM (
    SELECT f.*,
           RANK() OVER (PARTITION BY date_key ORDER BY max_temperature_c DESC) AS r_hot,
           RANK() OVER (PARTITION BY date_key ORDER BY min_temperature_c ASC)  AS r_cold
    FROM analytics.fct_weather_daily f
) f
JOIN analytics.dim_city c ON c.city_id = f.city_id
JOIN analytics.dim_date d ON d.date_key = f.date_key
GROUP BY d.full_date
ORDER BY d.full_date DESC;

-- 2. 7-day rolling average temperature per city
SELECT c.city,
       d.full_date,
       f.avg_temperature_c,
       AVG(f.avg_temperature_c) OVER (
           PARTITION BY f.city_id ORDER BY d.full_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
       ) AS rolling_7d_avg_c
FROM analytics.fct_weather_daily f
JOIN analytics.dim_city c ON c.city_id = f.city_id
JOIN analytics.dim_date d ON d.date_key = f.date_key
ORDER BY c.city, d.full_date;

-- 3. Weekend vs weekday rainfall by city
SELECT c.city,
       d.is_weekend,
       ROUND(CAST(AVG(f.total_precipitation_mm) AS NUMERIC), 2) AS avg_daily_rain_mm,
       SUM(f.rainy_hours) AS total_rainy_hours
FROM analytics.fct_weather_daily f
JOIN analytics.dim_city c ON c.city_id = f.city_id
JOIN analytics.dim_date d ON d.date_key = f.date_key
GROUP BY c.city, d.is_weekend
ORDER BY c.city, d.is_weekend;

-- 4. Warmest hour of the day on average, per city
SELECT city, observation_hour, avg_temp_c
FROM (
    SELECT c.city,
           h.observation_hour,
           AVG(h.temperature_c) AS avg_temp_c,
           ROW_NUMBER() OVER (PARTITION BY c.city ORDER BY AVG(h.temperature_c) DESC) AS rn
    FROM analytics.fct_weather_hourly h
    JOIN analytics.dim_city c ON c.city_id = h.city_id
    GROUP BY c.city, h.observation_hour
) t
WHERE rn = 1
ORDER BY city;
