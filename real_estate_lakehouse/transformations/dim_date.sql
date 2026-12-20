CREATE OR REFRESH MATERIALIZED VIEW gold.dim_date
COMMENT "Calendar dimension with one row per day from 2015-01-01 to 2035-12-31, plus an Unknown member (date_key = -1) for missing dates. day_of_week_number starts at 1 = Sunday."
AS
SELECT
  CAST(date_format(d, 'yyyyMMdd') AS INT)  AS date_key,
  d                                        AS full_date,
  extract(DAYOFWEEK FROM d)                AS day_of_week_number,
  date_format(d, 'EEEE')                   AS day_name,
  dayofmonth(d)                            AS day_of_month,
  dayofyear(d)                             AS day_of_year,
  weekofyear(d)                            AS iso_week_number,
  CAST(date_trunc('WEEK', d) AS DATE)      AS week_start_date,
  month(d)                                 AS month_number,
  date_format(d, 'MMMM')                   AS month_name,
  date_format(d, 'yyyy-MM')                AS year_month,
  trunc(d, 'MM')                           AS month_start_date,
  last_day(d)                              AS month_end_date,
  quarter(d)                               AS quarter_number,
  year(d)                                  AS year_number,
  extract(DAYOFWEEK FROM d) IN (1, 7)      AS is_weekend
FROM (
  SELECT explode(sequence(DATE'2015-01-01', DATE'2035-12-31', INTERVAL 1 DAY)) AS d
)
UNION ALL
SELECT
  -1, NULL, NULL, 'Unknown', NULL, NULL, NULL, NULL,
  NULL, 'Unknown', 'Unknown', NULL, NULL, NULL, NULL, NULL