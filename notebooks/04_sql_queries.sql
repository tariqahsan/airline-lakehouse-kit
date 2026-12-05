-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · SQL practice on the medallion tables
-- MAGIC Run cell by cell (attach to **Serverless Starter Warehouse** or serverless compute).
-- MAGIC Each query answers one question; try changing it before moving on.

-- COMMAND ----------

USE CATALOG mma_catalog;
USE SCHEMA mma;
SHOW TABLES;

-- COMMAND ----------

-- MAGIC %md ## 1 · How many rows survive each layer?

-- COMMAND ----------

SELECT 'bronze_flights' AS layer, count(*) AS rows FROM bronze_flights
UNION ALL SELECT 'silver_flights', count(*) FROM silver_flights
UNION ALL SELECT 'silver_flights_quarantine', count(*) FROM silver_flights_quarantine
UNION ALL SELECT 'gold_route_stats', count(*) FROM gold_route_stats
UNION ALL SELECT 'gold_itinerary_paths', count(*) FROM gold_itinerary_paths;

-- COMMAND ----------

-- MAGIC %md ## 2 · Bronze keeps duplicates and corrections — find flights that arrived more than once

-- COMMAND ----------

SELECT flight_id, count(*) AS copies,
       collect_list(status) AS statuses,
       collect_list(record_updated_utc) AS updated,
       collect_set(_source_file) AS files
FROM bronze_flights
GROUP BY flight_id
HAVING count(*) > 1
ORDER BY size(collect_set(_source_file)) DESC, flight_id
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md ## 3 · Which version did silver keep? (pick a flight_id from query 2)

-- COMMAND ----------

SELECT flight_id, status, actual_arr_utc, record_updated_utc, _source_file
FROM silver_flights
WHERE flight_id IN (SELECT flight_id FROM bronze_flights GROUP BY flight_id HAVING count(DISTINCT _source_file) > 1)
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md ## 4 · Why were rows quarantined?

-- COMMAND ----------

SELECT issue, count(*) AS rows, any_value(flight_id) AS example_flight
FROM silver_flights_quarantine
LATERAL VIEW explode(dq_issues) t AS issue
GROUP BY issue
ORDER BY rows DESC;

-- COMMAND ----------

-- MAGIC %md ## 5 · The 10 least punctual routes (at least 20 flights)

-- COMMAND ----------

SELECT airline_code, origin || ' -> ' || destination AS route, flights,
       on_time_pct, avg_arr_delay_min, p90_arr_delay_min
FROM gold_route_stats
WHERE flights >= 20
ORDER BY on_time_pct ASC
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md ## 6 · Busiest airports and how late their departures run

-- COMMAND ----------

SELECT iata, city, country, departures + arrivals AS movements, avg_dep_delay_min, passengers
FROM gold_airport_stats
ORDER BY movements DESC
LIMIT 15;

-- COMMAND ----------

-- MAGIC %md ## 7 · Airline league table

-- COMMAND ----------

SELECT airline_code, any_value(airline_name) AS airline,
       count(*) AS flights,
       round(100 * avg(CASE WHEN status = 'LANDED' THEN CAST(is_on_time AS INT) END), 1) AS on_time_pct,
       round(avg(arr_delay_min), 1) AS avg_arr_delay_min,
       round(100 * avg(CAST(status = 'CANCELLED' AS INT)), 2) AS cancel_pct,
       round(100 * avg(load_factor), 1) AS load_factor_pct
FROM silver_flights
GROUP BY airline_code
ORDER BY on_time_pct DESC;

-- COMMAND ----------

-- MAGIC %md ## 8 · Daily trend for one airline (switch the results to a line chart)

-- COMMAND ----------

SELECT flight_date, on_time_pct, avg_arr_delay_min, flights
FROM gold_daily_airline_kpis
WHERE airline_code = 'SKY'
ORDER BY flight_date;

-- COMMAND ----------

-- MAGIC %md ## 9 · Multi-leg trips with a tight connection (under 45 minutes)

-- COMMAND ----------

SELECT itinerary_id, path, legs, min_connection_min, final_arr_delay_min
FROM gold_itinerary_paths
WHERE tight_connections > 0
ORDER BY min_connection_min
LIMIT 20;

-- COMMAND ----------

-- MAGIC %md ## 10 · Every way to get from JFK to Singapore

-- COMMAND ----------

SELECT path, count(*) AS trips, round(avg(final_arr_delay_min), 1) AS avg_final_delay,
       round(avg(total_distance_km)) AS km
FROM gold_itinerary_paths
WHERE path_airports[0] = 'JFK' AND element_at(path_airports, -1) = 'SIN'
GROUP BY path
ORDER BY trips DESC;

-- COMMAND ----------

-- MAGIC %md ## 11 · Unpack an itinerary's legs (array of structs → rows)

-- COMMAND ----------

SELECT itinerary_id, leg.leg_seq, leg.origin, leg.destination, leg.flight_number,
       leg.dep_delay_min, leg.arr_delay_min, leg.connection_min
FROM gold_itinerary_paths
LATERAL VIEW explode(leg_details) t AS leg
WHERE legs = 3
ORDER BY itinerary_id, leg.leg_seq
LIMIT 30;

-- COMMAND ----------

-- MAGIC %md ## 12 · Delta features: history and time travel

-- COMMAND ----------

DESCRIBE HISTORY silver_flights;

-- COMMAND ----------

-- the table as it was at version 0 (before batch 2 was merged in)
SELECT count(*) AS rows_at_v0 FROM silver_flights VERSION AS OF 0;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 13 · Let the Databricks App read the gold tables
-- MAGIC Replace the id with the app's **service principal application ID** (app page → *Authorization* tab).
-- MAGIC Least privilege: the app only gets `SELECT` on the four gold tables.

-- COMMAND ----------

-- GRANT USE CATALOG ON CATALOG mma_catalog TO `00000000-0000-0000-0000-000000000000`;
-- GRANT USE SCHEMA  ON SCHEMA  mma_catalog.mma TO `00000000-0000-0000-0000-000000000000`;
-- GRANT SELECT ON TABLE mma_catalog.mma.gold_route_stats        TO `00000000-0000-0000-0000-000000000000`;
-- GRANT SELECT ON TABLE mma_catalog.mma.gold_airport_stats      TO `00000000-0000-0000-0000-000000000000`;
-- GRANT SELECT ON TABLE mma_catalog.mma.gold_itinerary_paths    TO `00000000-0000-0000-0000-000000000000`;
-- GRANT SELECT ON TABLE mma_catalog.mma.gold_daily_airline_kpis TO `00000000-0000-0000-0000-000000000000`;
