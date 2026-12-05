# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup — schema, volume and landing folders
# MAGIC
# MAGIC **Medallion lab: airline routes and flights**
# MAGIC
# MAGIC | Layer | What it holds | Tables |
# MAGIC |---|---|---|
# MAGIC | **Landing** | raw CSV files in a Unity Catalog *volume* | `/Volumes/mma_catalog/mma/raw_landing/...` |
# MAGIC | **Bronze** | the files exactly as received (all strings) + ingest metadata | `bronze_airports`, `bronze_flights` |
# MAGIC | **Silver** | cleaned, typed, de-duplicated, validated, enriched | `silver_airports`, `silver_flights`, `silver_flights_quarantine` |
# MAGIC | **Gold** | business-level aggregates the app and dashboards read | `gold_route_stats`, `gold_airport_stats`, `gold_itinerary_paths`, `gold_daily_airline_kpis` |
# MAGIC
# MAGIC Run this notebook once. It works on **Databricks Free Edition** (serverless compute).

# COMMAND ----------

CATALOG = "mma_catalog"
SCHEMA  = "mma"
VOLUME  = "raw_landing"
BASE    = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA} COMMENT 'Medallion lab - airline routes'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME} COMMENT 'Landing zone for raw CSV uploads'")

# One folder per source. Auto Loader watches a folder, so each source gets its own.
for sub in ("airports", "flights", "_checkpoints"):
    dbutils.fs.mkdirs(f"{BASE}/{sub}")

display(dbutils.fs.ls(BASE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upload the CSV files (UI — no code)
# MAGIC
# MAGIC 1. Left sidebar → **Catalog** → `mma_catalog` → `mma` → **Volumes** → `raw_landing`.
# MAGIC 2. Open the **airports** folder → **Upload to this volume** → choose `airports.csv`.
# MAGIC 3. Open the **flights** folder → upload **only `flights_batch1.csv`** for now.
# MAGIC    (`flights_batch2.csv` is uploaded later to show *incremental* ingestion.)
# MAGIC
# MAGIC Then run the next cell to check the files landed.

# COMMAND ----------

for sub in ("airports", "flights"):
    print(f"--- {sub} ---")
    for f in dbutils.fs.ls(f"{BASE}/{sub}"):
        print(f"{f.name:28s} {f.size:>10,d} bytes")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Peek at a raw file before loading it
# MAGIC `read_files` lets SQL read a file straight from the volume — handy for a first look.

# COMMAND ----------

display(spark.sql(f"""
  SELECT * FROM read_files('{BASE}/flights/', format => 'csv', header => true)
  LIMIT 10
"""))
