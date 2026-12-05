-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Gold — business-ready tables (SQL)
-- MAGIC
-- MAGIC Gold tables answer questions directly. Each is rebuilt from silver with
-- MAGIC `CREATE OR REPLACE TABLE ... AS SELECT` — Delta keeps the old versions, so you can still
-- MAGIC time-travel back.
-- MAGIC
-- MAGIC | Table | Grain (one row per) | Used by |
-- MAGIC |---|---|---|
-- MAGIC | `gold_route_stats` | airline + origin + destination | map arcs (ant trails) |
-- MAGIC | `gold_airport_stats` | airport | map nodes |
-- MAGIC | `gold_itinerary_paths` | itinerary (multi-leg trip) | map path search |
-- MAGIC | `gold_daily_airline_kpis` | day + airline | trend queries / dashboards |

-- COMMAND ----------

USE CATALOG mma_catalog;
USE SCHEMA mma;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## gold_route_stats — one row per airline route

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_route_stats
COMMENT 'Per airline route (origin -> destination): volume, delays, on-time %, load factor'
AS
SELECT
  airline_code,
  any_value(airline_name)                                    AS airline_name,
  origin, any_value(origin_city) AS origin_city, any_value(origin_lat) AS origin_lat, any_value(origin_lon) AS origin_lon,
  destination, any_value(dest_city) AS dest_city, any_value(dest_lat) AS dest_lat, any_value(dest_lon) AS dest_lon,
  any_value(distance_km)                                     AS distance_km,
  count(*)                                                   AS flights,
  count_if(status = 'CANCELLED')                             AS cancelled,
  count_if(status = 'DIVERTED')                              AS diverted,
  round(100 * count_if(is_on_time) / nullif(count_if(status = 'LANDED'), 0), 1) AS on_time_pct,
  round(avg(dep_delay_min), 1)                               AS avg_dep_delay_min,
  round(avg(arr_delay_min), 1)                               AS avg_arr_delay_min,
  percentile_approx(arr_delay_min, 0.9)                      AS p90_arr_delay_min,
  sum(passengers)                                            AS passengers,
  round(100 * sum(passengers) / nullif(sum(CASE WHEN status <> 'CANCELLED' THEN seats END), 0), 1) AS load_factor_pct,
  min(flight_date)                                           AS first_flight_date,
  max(flight_date)                                           AS last_flight_date
FROM silver_flights
GROUP BY airline_code, origin, destination;

SELECT * FROM gold_route_stats ORDER BY flights DESC LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## gold_airport_stats — departures + arrivals per airport

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_airport_stats
COMMENT 'Per airport: departures, arrivals, passengers, average delays'
AS
WITH dep AS (
  SELECT origin AS iata, count(*) AS departures, count_if(status = 'CANCELLED') AS cancelled_departures,
         round(avg(dep_delay_min), 1) AS avg_dep_delay_min, sum(passengers) AS passengers_out,
         count(DISTINCT airline_code) AS airlines
  FROM silver_flights GROUP BY origin
), arr AS (
  SELECT destination AS iata, count(*) AS arrivals,
         round(avg(arr_delay_min), 1) AS avg_arr_delay_min, sum(passengers) AS passengers_in
  FROM silver_flights GROUP BY destination
)
SELECT a.iata, a.name, a.city, a.country, a.region, a.lat, a.lon,
       coalesce(dep.departures, 0)           AS departures,
       coalesce(arr.arrivals, 0)             AS arrivals,
       coalesce(dep.cancelled_departures, 0) AS cancelled_departures,
       dep.avg_dep_delay_min,
       arr.avg_arr_delay_min,
       coalesce(dep.passengers_out, 0) + coalesce(arr.passengers_in, 0) AS passengers,
       coalesce(dep.airlines, 0)             AS airlines
FROM silver_airports a
LEFT JOIN dep ON dep.iata = a.iata
LEFT JOIN arr ON arr.iata = a.iata;

SELECT * FROM gold_airport_stats ORDER BY departures + arrivals DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## gold_itinerary_paths — multi-leg trips as a path
-- MAGIC Teaching points:
-- MAGIC * `lag() OVER (PARTITION BY itinerary_id ORDER BY leg_seq)` → the previous leg's arrival, to get the
-- MAGIC   **connection time** at each stop.
-- MAGIC * `collect_list(struct(...))` + `array_sort` → the legs in order, as an array.
-- MAGIC * `transform()` → build the path string `JFK -> LHR -> DXB`.
-- MAGIC * `is_complete = false` when a leg was quarantined in silver.

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_itinerary_paths
COMMENT 'One row per itinerary: ordered airport path, legs, connections, end-to-end delay'
AS
WITH legs AS (
  SELECT *,
         round((unix_timestamp(actual_dep_utc) - unix_timestamp(lag(actual_arr_utc) OVER w)) / 60) AS connection_min
  FROM silver_flights
  WINDOW w AS (PARTITION BY itinerary_id ORDER BY leg_seq)
), agg AS (
  SELECT itinerary_id,
         any_value(airline_code) AS airline_code,
         any_value(airline_name) AS airline_name,
         array_sort(collect_list(struct(leg_seq, origin, destination, flight_number, status,
                                        sched_dep_utc, dep_delay_min, arr_delay_min,
                                        distance_km, connection_min))) AS leg_details,
         count(*)                AS legs,
         max(leg_seq)            AS legs_expected,
         min(sched_dep_utc)      AS trip_sched_dep_utc,
         min(flight_date)        AS trip_date,
         sum(distance_km)        AS total_distance_km,
         min(connection_min)     AS min_connection_min,
         count_if(connection_min < 45) AS tight_connections,
         count_if(status = 'CANCELLED') AS cancelled_legs
  FROM legs
  GROUP BY itinerary_id
)
SELECT itinerary_id, airline_code, airline_name,
       concat_ws(' -> ', concat(transform(leg_details, l -> l.origin),
                                array(element_at(leg_details, -1).destination)))   AS path,
       concat(transform(leg_details, l -> l.origin),
              array(element_at(leg_details, -1).destination))                     AS path_airports,
       legs,
       legs = legs_expected AND element_at(leg_details, 1).leg_seq = 1           AS is_complete,
       trip_date, trip_sched_dep_utc, total_distance_km,
       element_at(leg_details, -1).arr_delay_min                                 AS final_arr_delay_min,
       min_connection_min, tight_connections, cancelled_legs,
       leg_details
FROM agg;

SELECT itinerary_id, path, legs, is_complete, final_arr_delay_min, min_connection_min
FROM gold_itinerary_paths WHERE legs >= 3 ORDER BY final_arr_delay_min DESC LIMIT 20;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## gold_daily_airline_kpis — trend table

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_daily_airline_kpis
COMMENT 'Per day and airline: flights, on-time %, average arrival delay, cancellations, passengers'
AS
SELECT flight_date, airline_code, any_value(airline_name) AS airline_name,
       count(*)                       AS flights,
       round(100 * count_if(is_on_time) / nullif(count_if(status = 'LANDED'), 0), 1) AS on_time_pct,
       round(avg(arr_delay_min), 1)   AS avg_arr_delay_min,
       count_if(status = 'CANCELLED') AS cancelled,
       sum(passengers)                AS passengers
FROM silver_flights
GROUP BY flight_date, airline_code;

SELECT * FROM gold_daily_airline_kpis ORDER BY flight_date, airline_code;
