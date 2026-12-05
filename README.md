# Airline Lakehouse Lab — CSV → Bronze → Silver → Gold → Databricks App

A hands-on lab for students on **Databricks Free Edition**. Mock airline flight data is uploaded to a
Unity Catalog volume, refined through the medallion layers, queried with SQL, and shown on a global
CARTO / Leaflet map with animated "ant trail" routes.

```
airline-lakehouse-kit/
├── data/
│   ├── generate_mock_flights.py   # makes the CSVs (re-run with --seed for a new data set)
│   ├── airports.csv               # 40 real airports with lat/lon
│   ├── flights_batch1.csv         # Nov 1–20 flight legs (deliberately a bit dirty)
│   └── flights_batch2.csv         # Nov 21–30 legs + late corrections to batch-1 flights
├── notebooks/
│   ├── 00_setup.py                # schema, volume, landing folders, upload instructions
│   ├── 01_bronze_ingest.py        # batch (airports) + Auto Loader (flights) → bronze
│   ├── 02_silver_transform.py     # clean, de-dup, validate, quarantine, enrich, MERGE
│   ├── 03_gold_aggregate.sql      # route / airport / itinerary / daily KPI tables
│   └── 04_sql_queries.sql         # 12 practice queries + GRANTs for the app
└── app/                           # Databricks App (Flask)
    ├── app.py                     # serves the page + /api/data JSON
    ├── flight_map.py              # SQL against the gold tables (service-principal OAuth)
    ├── static/index.html          # Leaflet map, ant trails, search, itinerary paths
    ├── app.yaml
    └── requirements.txt
```

## The data

One row = one **flight leg**. Legs of the same trip share an `itinerary_id` and are numbered by
`leg_seq`, so a trip like `NRT -> LAX -> JFK -> YYZ` is three rows. Five fictional airlines fly
hub-and-spoke networks between real airports.

Dirty data the silver layer has to deal with (about 3% of rows):

| Problem | Example | Silver handles it by |
|---|---|---|
| Case / whitespace | `" jfk"` | `upper(trim())` |
| Second timestamp format | `11/05/2026 14:30` | `try_to_timestamp` with two patterns |
| Garbage timestamps | `N/A`, empty | → NULL → quarantine if it was the scheduled departure |
| Exact duplicates | same row twice | `row_number()` keep 1 |
| Late corrections (batch 2) | same `flight_id`, newer `record_updated_utc` | newest wins, `MERGE` updates |
| Unknown airport | `XXX` | quarantine |
| Origin = destination | `JFK → JFK` | quarantine |
| Bad passengers | `-5`, or more than seats | quarantine |

## Lab steps (Free Edition)

1. **Import the notebooks.** Workspace → your folder → ⋮ → **Import** → select the files in
   `notebooks/`. (The `# Databricks notebook source` header makes them notebooks.)
2. **Run `00_setup`.** Creates the `mma_catalog.mma` schema (if missing), the `raw_landing` volume
   and the `airports/` and `flights/` folders.
3. **Upload the CSVs through the UI.** Catalog → `mma_catalog` → `mma` → Volumes → `raw_landing`:
   * `airports.csv` → into `airports/`
   * `flights_batch1.csv` → into `flights/` (**only batch 1 for now**)
4. **Run `01_bronze_ingest`.** Shows rows per source file.
5. **Run `02_silver_transform`** then **`03_gold_aggregate`**.
6. **Incremental exercise:** upload `flights_batch2.csv` to `flights/`, re-run 01 → 02 → 03.
   * 01 loads **only the new file** (Auto Loader checkpoint).
   * 02's `MERGE` **inserts** new flights and **updates** the corrected ones. `DESCRIBE HISTORY`
     shows the counts.
7. **Run `04_sql_queries`** on the SQL warehouse. Query 12 time-travels to version 0 (before batch 2).

Expected after both batches: ~8,364 bronze rows → ~8,130 silver, ~86 quarantined, ~168 airline routes,
~4,200 itineraries (about 700 with three legs).

## Deploy the app (Databricks Apps)

1. **Upload the app folder.** Workspace → your folder → create folder `airline-route-explorer` →
   Import / upload the contents of `app/` keeping `static/index.html` in a `static` subfolder.
2. **Create the app.** Compute → **Apps** → **Create app** → *Create a custom app* → name
   `airline-route-explorer`.
3. **Add the SQL warehouse resource.** In the create dialog (or later via *Edit*): **Add resource →
   SQL warehouse** → *Serverless Starter Warehouse* → permission **Can use** → resource key
   **`sql-warehouse`**. `app.yaml` reads its ID with `valueFrom: sql-warehouse`; no IDs or tokens
   are hard-coded.
4. **Grant the app's service principal read access to gold.** Copy the app's service-principal
   application ID from the app's *Authorization* tab and run the `GRANT` statements at the end of
   `04_sql_queries.sql`. You can also use Catalog Explorer → table → *Permissions*.
5. **Set the basemap key.** CARTO tiles need a key, or every tile shows "API KEY REQUIRED". Put it at
   the end of `BASEMAP_URL` in `app.yaml` (`...png?key=<your key>`). Free keys are at
   carto.com/basemaps/apikey.
6. **Deploy.** App page → **Deploy** → choose the workspace folder from step 1. Hard-refresh the
   browser (Ctrl+Shift+R) after a redeploy.
7. Open the app URL.

If the page shows *"Could not load the gold tables"*, the message includes the warehouse error. It is
almost always a missing GRANT (step 4) or a missing warehouse resource (step 3).

**Free Edition limits:** up to 3 apps per account, and an app stops automatically 24 hours after it
was started or deployed. Start it again from the app page before class.

### Using the app

* **Header toggle:** color routes by on-time %, average arrival delay, or flight volume.
* **Ant trails** march from origin to destination. Slower ants mean more average delay, and a thicker
  trail means more flights. Use **PAUSE** to freeze them.
* **Search box:**
  * `JFK` or `London` shows that airport's routes and the itineraries passing through it.
  * `JFK>SIN` shows direct routes plus every connecting itinerary.
  * `IT004117` draws that trip leg by leg, with per-leg delays and connection times.
* **Airline** and **min flights** filters. Click a list item or a trail to zoom in; click an airport
  to focus on it.

### Run the app locally (optional)
```bash
cd app
pip install -r requirements.txt
# against a real workspace (uses your Databricks CLI profile / env auth):
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<id> python app.py
# or offline from a saved payload:  curl <app-url>/api/data > payload.json
LOCAL_PAYLOAD=payload.json python app.py      # → http://localhost:8000
```

## How it maps to the Flow Path Explorer

| Flow Explorer (DISN) | This lab |
|---|---|
| `Flow_Path` string of routers + CCSD hops | `gold_itinerary_paths.path` + `leg_details` array |
| Cumulative latency color ramp | on-time % / arrival delay ramp (same green → amber → red) |
| `load_query_df()` with `Config()` OAuth | same pattern, warehouse from `valueFrom: sql-warehouse` |
| HTML rendered in Python with JSON injected | static `index.html` + `/api/data` JSON (easier for students to edit) |
| `CACHE_TTL_SECONDS` | same, plus `/api/refresh` to force a reload after re-running gold |
