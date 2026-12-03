-- One calendar row per partition date, created on first load of that date.
INSERT INTO analytics.dim_date
    (date_key, full_date, year, quarter, month, month_name, day, day_of_week, is_weekend)
SELECT CAST(TO_CHAR(d.full_date, 'YYYYMMDD') AS INTEGER),
       d.full_date,
       CAST(EXTRACT(YEAR    FROM d.full_date) AS SMALLINT),
       CAST(EXTRACT(QUARTER FROM d.full_date) AS SMALLINT),
       CAST(EXTRACT(MONTH   FROM d.full_date) AS SMALLINT),
       TRIM(TO_CHAR(d.full_date, 'Month')),
       CAST(EXTRACT(DAY     FROM d.full_date) AS SMALLINT),
       CAST(EXTRACT(DOW     FROM d.full_date) AS SMALLINT),
       EXTRACT(DOW FROM d.full_date) IN (0, 6)
FROM (SELECT CAST(%(ds)s AS DATE) AS full_date) d
WHERE NOT EXISTS (SELECT 1 FROM analytics.dim_date x WHERE x.full_date = d.full_date)
