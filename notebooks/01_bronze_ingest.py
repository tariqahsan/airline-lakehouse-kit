# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze — land the raw files as Delta tables
# MAGIC
# MAGIC **Bronze rules**
# MAGIC * Keep the data **exactly as received**: every column stays a string, nothing is fixed or dropped.
# MAGIC * Add **lineage columns**: which file each row came from and when it was loaded.
# MAGIC * Loads must be **safe to re-run**.
# MAGIC
# MAGIC Two techniques are shown:
# MAGIC 1. `airports` — a small reference file → plain batch read, **overwrite** each run.
# MAGIC 2. `flights` — files keep arriving → **Auto Loader** (`cloudFiles`), which remembers which
# MAGIC    files it already loaded and only **appends new ones**.

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG, SCHEMA, VOLUME = "mma_catalog", "mma", "raw_landing"
FQ   = f"{CATALOG}.{SCHEMA}"
BASE = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Airports (batch, overwrite)

# COMMAND ----------

bronze_airports = (
    spark.read
         .option("header", "true")              # no inferSchema: bronze keeps everything as string
         .csv(f"{BASE}/airports/")
         .select("*",
                 F.col("_metadata.file_path").alias("_source_file"),
                 F.current_timestamp().alias("_ingested_at"))
)

(bronze_airports.write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{FQ}.bronze_airports"))

display(spark.table(f"{FQ}.bronze_airports").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Flights (Auto Loader, incremental append)
# MAGIC
# MAGIC * `cloudFiles.schemaLocation` — where Auto Loader stores the schema it found.
# MAGIC * `checkpointLocation` — where it records **which files are already loaded**.
# MAGIC * `trigger(availableNow=True)` — process whatever is new, then stop (a batch-style stream;
# MAGIC   this is the trigger serverless compute supports).
# MAGIC * `_rescued_data` — Auto Loader puts anything that does not fit the schema here instead of losing it.

# COMMAND ----------

CHECKPOINT = f"{BASE}/_checkpoints/bronze_flights"

query = (
    spark.readStream
         .format("cloudFiles")
         .option("cloudFiles.format", "csv")
         .option("header", "true")
         .option("cloudFiles.schemaLocation", f"{CHECKPOINT}/schema")
         .load(f"{BASE}/flights/")
         .select("*",
                 F.col("_metadata.file_path").alias("_source_file"),
                 F.current_timestamp().alias("_ingested_at"))
         .writeStream
         .option("checkpointLocation", CHECKPOINT)
         .trigger(availableNow=True)
         .toTable(f"{FQ}.bronze_flights")
)
query.awaitTermination()
print("rows loaded this run:", sum(p.get("numInputRows", 0) for p in query.recentProgress))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Check what landed — rows per source file

# COMMAND ----------

display(spark.sql(f"""
  SELECT _source_file, count(*) AS rows, min(_ingested_at) AS loaded_at
  FROM {FQ}.bronze_flights
  GROUP BY _source_file
  ORDER BY loaded_at
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 🧪 Exercise — incremental load
# MAGIC 1. Re-run the Auto Loader cell **without uploading anything**. → `rows loaded this run: 0`
# MAGIC 2. Upload **`flights_batch2.csv`** into `raw_landing/flights/`.
# MAGIC 3. Re-run the Auto Loader cell. → only the new file's rows are appended.
# MAGIC 4. Re-run the check cell: two source files now.
# MAGIC
# MAGIC `flights_batch2.csv` also carries **late corrections** for some batch-1 flights (same `flight_id`,
# MAGIC newer `record_updated_utc`). Bronze keeps **both** versions — silver decides which one wins.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Start over (optional)
# MAGIC Uncomment to drop bronze_flights **and** its checkpoint, so Auto Loader re-reads every file.
# MAGIC Dropping only the table is not enough — the checkpoint would still say the files were loaded.

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {FQ}.bronze_flights")
# dbutils.fs.rm(CHECKPOINT, recurse=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ### The same load in SQL: `COPY INTO`
# MAGIC `COPY INTO` is also idempotent (it skips files it already loaded). Shown for comparison only — use
# MAGIC one method per table, not both.
# MAGIC ```sql
# MAGIC CREATE TABLE IF NOT EXISTS mma_catalog.mma.bronze_flights_copyinto;
# MAGIC COPY INTO mma_catalog.mma.bronze_flights_copyinto
# MAGIC FROM (SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
# MAGIC       FROM '/Volumes/mma_catalog/mma/raw_landing/flights/')
# MAGIC FILEFORMAT = CSV
# MAGIC FORMAT_OPTIONS ('header' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true');
# MAGIC ```
