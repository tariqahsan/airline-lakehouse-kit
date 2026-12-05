# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver — clean, type, de-duplicate, validate, enrich
# MAGIC
# MAGIC | Step | Problem in bronze | Fix |
# MAGIC |---|---|---|
# MAGIC | 1 Standardize | `" jfk"`, strings everywhere, two timestamp formats | `upper(trim())`, `try_cast`, `try_to_timestamp` with two formats |
# MAGIC | 2 De-duplicate | exact duplicates, late corrections | keep the newest `record_updated_utc` per `flight_id` |
# MAGIC | 3 Validate | unknown airports, origin = destination, bad passengers, missing times | rule checks → good rows to silver, bad rows to **quarantine** |
# MAGIC | 4 Enrich | no coordinates, no delay figures | join airports, compute distance and delays |
# MAGIC | 5 Write | re-runs must not duplicate | `MERGE` (upsert) on `flight_id` |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG, SCHEMA = "mma_catalog", "mma"
FQ = f"{CATALOG}.{SCHEMA}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## silver_airports (small reference table)

# COMMAND ----------

silver_airports = (
    spark.table(f"{FQ}.bronze_airports")
         .select(F.upper(F.trim("iata")).alias("iata"),
                 F.trim("name").alias("name"), F.trim("city").alias("city"),
                 F.trim("country").alias("country"), F.trim("region").alias("region"),
                 F.expr("try_cast(lat AS DOUBLE)").alias("lat"),
                 F.expr("try_cast(lon AS DOUBLE)").alias("lon"),
                 F.trim("timezone").alias("timezone"))
         .where("iata IS NOT NULL AND lat IS NOT NULL AND lon IS NOT NULL")
         .dropDuplicates(["iata"])
)
silver_airports.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.silver_airports")
print(spark.table(f"{FQ}.silver_airports").count(), "airports")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 · Standardize types and formats

# COMMAND ----------

def ts(col):
    """Accept 'yyyy-MM-dd HH:mm:ss' or 'MM/dd/yyyy HH:mm'; anything else ('N/A', '') -> NULL."""
    return F.expr(f"coalesce(try_to_timestamp(trim({col}), 'yyyy-MM-dd HH:mm:ss'), "
                  f"try_to_timestamp(trim({col}), 'MM/dd/yyyy HH:mm'))")

def code(col):
    return F.upper(F.trim(F.col(col)))

bronze = spark.table(f"{FQ}.bronze_flights")

std = bronze.select(
    F.trim("flight_id").alias("flight_id"),
    F.trim("itinerary_id").alias("itinerary_id"),
    F.expr("try_cast(leg_seq AS INT)").alias("leg_seq"),
    code("airline_code").alias("airline_code"),
    F.trim("airline_name").alias("airline_name"),
    code("flight_number").alias("flight_number"),
    code("origin").alias("origin"),
    code("destination").alias("destination"),
    ts("sched_dep_utc").alias("sched_dep_utc"),
    ts("sched_arr_utc").alias("sched_arr_utc"),
    ts("actual_dep_utc").alias("actual_dep_utc"),
    ts("actual_arr_utc").alias("actual_arr_utc"),
    code("status").alias("status"),
    F.trim("aircraft_type").alias("aircraft_type"),
    F.expr("try_cast(seats AS INT)").alias("seats"),
    F.expr("try_cast(passengers AS INT)").alias("passengers"),
    ts("record_updated_utc").alias("record_updated_utc"),
    "_source_file", "_ingested_at",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 · De-duplicate — newest record per flight wins
# MAGIC `row_number()` over a window: rank each flight's rows newest-first and keep rank 1.
# MAGIC This removes exact duplicates **and** applies the late corrections from batch 2.

# COMMAND ----------

w = Window.partitionBy("flight_id").orderBy(F.col("record_updated_utc").desc_nulls_last(),
                                            F.col("_ingested_at").desc())
latest = (std.withColumn("_rn", F.row_number().over(w))
             .where("_rn = 1").drop("_rn"))

print(f"bronze rows: {std.count():,}  ->  after de-dup: {latest.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 · Validate — every row gets a list of issues (empty = good)

# COMMAND ----------

ap = spark.table(f"{FQ}.silver_airports")
o = ap.select(*[F.col(c).alias(f"origin_{c}") for c in ("iata", "city", "country", "region", "lat", "lon")])
d = ap.select(*[F.col(c).alias(f"dest_{c}") for c in ("iata", "city", "country", "region", "lat", "lon")])

joined = (latest.join(o, latest.origin == o.origin_iata, "left")
                .join(d, latest.destination == d.dest_iata, "left"))

def rule(cond, name):
    return F.when(cond, F.lit(name))

checks = F.array(
    rule(F.col("flight_id").isNull(), "missing_flight_id"),
    rule(F.col("origin_iata").isNull(), "unknown_origin"),
    rule(F.col("dest_iata").isNull(), "unknown_destination"),
    rule(F.col("origin") == F.col("destination"), "origin_equals_destination"),
    rule(F.col("sched_dep_utc").isNull(), "missing_sched_dep"),
    rule(F.col("sched_arr_utc").isNull(), "missing_sched_arr"),
    rule(F.col("sched_arr_utc") <= F.col("sched_dep_utc"), "arrival_before_departure"),
    rule(F.col("passengers").isNull() | (F.col("passengers") < 0), "invalid_passengers"),
    rule(F.col("passengers") > F.col("seats"), "passengers_exceed_seats"),
    rule(~F.col("status").isin("LANDED", "CANCELLED", "DIVERTED"), "unknown_status"),
)
validated = joined.withColumn("dq_issues", F.filter(checks, lambda x: x.isNotNull()))

good = validated.where(F.size("dq_issues") == 0)
bad  = validated.where(F.size("dq_issues") > 0)

(bad.select("flight_id", "itinerary_id", "origin", "destination", "sched_dep_utc", "passengers",
            "seats", "status", "dq_issues", "_source_file", "_ingested_at")
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(f"{FQ}.silver_flights_quarantine"))

display(spark.sql(f"""
  SELECT issue, count(*) AS rows
  FROM {FQ}.silver_flights_quarantine LATERAL VIEW explode(dq_issues) t AS issue
  GROUP BY issue ORDER BY rows DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 · Enrich — distance, delays, on-time flag
# MAGIC Distance uses the **haversine** formula (great-circle distance between two lat/lon points).

# COMMAND ----------

minutes = lambda a, b: (F.unix_timestamp(a) - F.unix_timestamp(b)) / 60.0

silver = (
    good.withColumn("distance_km", F.round(F.expr("""
              2 * 6371 * asin(sqrt(
                  pow(sin(radians(dest_lat - origin_lat) / 2), 2) +
                  cos(radians(origin_lat)) * cos(radians(dest_lat)) *
                  pow(sin(radians(dest_lon - origin_lon) / 2), 2)))"""), 0))
        .withColumn("dep_delay_min", F.round(minutes("actual_dep_utc", "sched_dep_utc"), 0).cast("int"))
        .withColumn("arr_delay_min", F.round(minutes("actual_arr_utc", "sched_arr_utc"), 0).cast("int"))
        .withColumn("block_min", F.round(minutes("sched_arr_utc", "sched_dep_utc"), 0).cast("int"))
        .withColumn("is_on_time", (F.col("status") == "LANDED") & (F.col("arr_delay_min") <= 15))
        .withColumn("load_factor", F.round(F.col("passengers") / F.col("seats"), 3))
        .withColumn("flight_date", F.to_date("sched_dep_utc"))
        .select("flight_id", "itinerary_id", "leg_seq", "airline_code", "airline_name", "flight_number",
                "origin", "origin_city", "origin_country", "origin_region", "origin_lat", "origin_lon",
                "destination", "dest_city", "dest_country", "dest_region", "dest_lat", "dest_lon",
                "flight_date", "sched_dep_utc", "sched_arr_utc", "actual_dep_utc", "actual_arr_utc",
                "status", "aircraft_type", "seats", "passengers", "load_factor",
                "distance_km", "block_min", "dep_delay_min", "arr_delay_min", "is_on_time",
                "record_updated_utc", "_source_file", "_ingested_at")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 · Write with `MERGE` (upsert)
# MAGIC * First run: create the table.
# MAGIC * Later runs: update a flight **only if the incoming record is newer**, insert new flights.
# MAGIC   Running this notebook twice never duplicates rows.

# COMMAND ----------

target = f"{FQ}.silver_flights"

if not spark.catalog.tableExists(target):
    silver.write.saveAsTable(target)
    print("created", target)
else:
    silver.createOrReplaceTempView("silver_updates")
    spark.sql(f"""
      MERGE INTO {target} t
      USING silver_updates s
      ON t.flight_id = s.flight_id
      WHEN MATCHED AND s.record_updated_utc > t.record_updated_utc THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *
    """)
    print("merged into", target)

display(spark.sql(f"""
  SELECT (SELECT count(*) FROM {FQ}.bronze_flights)            AS bronze_rows,
         (SELECT count(*) FROM {FQ}.silver_flights)            AS silver_rows,
         (SELECT count(*) FROM {FQ}.silver_flights_quarantine) AS quarantined_rows"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### See the MERGE in the table history
# MAGIC After batch 2 + a re-run, `operationMetrics` shows how many rows were **updated** vs **inserted**.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {target}")
             .select("version", "timestamp", "operation", "operationMetrics"))
