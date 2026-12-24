# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.airline_gold.dim_date AS
# MAGIC SELECT DISTINCT
# MAGIC     CAST(date_format(flight_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC     flight_date AS date_day,
# MAGIC     year(flight_date) AS year,
# MAGIC     month(flight_date) AS month,
# MAGIC     date_format(flight_date, 'EEEE') AS day_name,
# MAGIC     dayofweek(flight_date) IN (1, 7) AS is_weekend
# MAGIC FROM workspace.airline_silver.flights;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.airline_gold.dim_carrier AS
# MAGIC WITH names AS (
# MAGIC     SELECT * FROM VALUES
# MAGIC         ('AA', 'American Airlines'), ('AS', 'Alaska Airlines'), ('B6', 'JetBlue Airways'),
# MAGIC         ('DL', 'Delta Air Lines'), ('F9', 'Frontier Airlines'), ('G4', 'Allegiant Air'),
# MAGIC         ('HA', 'Hawaiian Airlines'), ('MQ', 'Envoy Air'), ('NK', 'Spirit Airlines'),
# MAGIC         ('OH', 'PSA Airlines'), ('OO', 'SkyWest Airlines'), ('UA', 'United Airlines'),
# MAGIC         ('WN', 'Southwest Airlines'), ('YX', 'Republic Airways'), ('9E', 'Endeavor Air')
# MAGIC     AS t(carrier_code, carrier_name)
# MAGIC )
# MAGIC SELECT f.carrier_code, coalesce(n.carrier_name, 'Unknown') AS carrier_name
# MAGIC FROM (SELECT DISTINCT carrier_code FROM workspace.airline_silver.flights) AS f
# MAGIC LEFT JOIN names AS n ON n.carrier_code = f.carrier_code;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.airline_gold.fact_flights AS
# MAGIC SELECT
# MAGIC     sha2(concat_ws('|', flight_date, carrier_code, flight_number,
# MAGIC                    origin_code, dest_code, sched_dep_time), 256) AS flight_id,
# MAGIC     CAST(date_format(flight_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC     carrier_code,
# MAGIC     origin_code,
# MAGIC     dest_code,
# MAGIC     flight_number,
# MAGIC     tail_number,
# MAGIC     CAST(substr(sched_dep_time, 1, 2) AS INT) AS sched_dep_hour,
# MAGIC     dep_delay_min,
# MAGIC     arr_delay_min,
# MAGIC     arr_delay_min >= 15 AS is_late,
# MAGIC     is_cancelled,
# MAGIC     is_diverted,
# MAGIC     distance_miles,
# MAGIC     period
# MAGIC FROM workspace.airline_silver.flights;
# MAGIC
# MAGIC CREATE OR REPLACE TABLE workspace.airline_gold.mart_carrier_monthly AS
# MAGIC WITH monthly AS (
# MAGIC     SELECT
# MAGIC         period AS flight_month,
# MAGIC         carrier_code,
# MAGIC         count(*) AS flights,
# MAGIC         count_if(is_cancelled) AS cancelled_flights,
# MAGIC         count(is_late) AS measured_flights,
# MAGIC         count_if(is_late) AS late_flights,
# MAGIC         round(avg(arr_delay_min), 1) AS avg_arr_delay_min
# MAGIC     FROM workspace.airline_gold.fact_flights
# MAGIC     GROUP BY period, carrier_code
# MAGIC )
# MAGIC SELECT
# MAGIC     m.flight_month,
# MAGIC     c.carrier_name,
# MAGIC     m.flights,
# MAGIC     round(100 * (1 - m.late_flights / nullif(m.measured_flights, 0)), 2) AS on_time_pct,
# MAGIC     round(100 * m.cancelled_flights / m.flights, 2) AS cancelled_pct,
# MAGIC     m.avg_arr_delay_min,
# MAGIC     rank() OVER (
# MAGIC         PARTITION BY m.flight_month
# MAGIC         ORDER BY m.late_flights / nullif(m.measured_flights, 0)
# MAGIC     ) AS on_time_rank
# MAGIC FROM monthly AS m
# MAGIC JOIN workspace.airline_gold.dim_carrier AS c ON c.carrier_code = m.carrier_code;