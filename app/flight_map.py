"""
flight_map.py  -  data access for the Airline Route Explorer (Databricks App)

Reads the GOLD tables built by notebooks/03_gold_aggregate.sql through the SQL warehouse
and returns one JSON-ready payload:

    {meta:{...}, routes:[...], airports:[...], itineraries:[...]}

Auth: the app's own service principal (OAuth). Databricks Apps injects its credentials, and
databricks.sdk Config() picks them up - no tokens in code or app.yaml.

Env (set in app.yaml):
    DATABRICKS_WAREHOUSE_ID   from the app's SQL-warehouse resource  (valueFrom: sql-warehouse)
    DATABRICKS_HTTP_PATH      optional; overrides the warehouse id
    CATALOG / SCHEMA          default mma_catalog / mma
    MAX_ITINERARIES           multi-leg itineraries sent to the browser (default 3000)
"""
import json
import math
import os
from datetime import datetime, timezone

CATALOG = os.environ.get("CATALOG", "mma_catalog")
SCHEMA = os.environ.get("SCHEMA", "mma")
FQ = f"{CATALOG}.{SCHEMA}"
MAX_ITIN = int(os.environ.get("MAX_ITINERARIES", "3000"))

ROUTES_SQL = f"""
SELECT airline_code, airline_name, origin, origin_city, origin_lat, origin_lon,
       destination, dest_city, dest_lat, dest_lon, distance_km, flights, cancelled, diverted,
       on_time_pct, avg_dep_delay_min, avg_arr_delay_min, p90_arr_delay_min,
       passengers, load_factor_pct,
       CAST(first_flight_date AS STRING) AS first_date, CAST(last_flight_date AS STRING) AS last_date
FROM {FQ}.gold_route_stats
"""

AIRPORTS_SQL = f"""
SELECT iata, name, city, country, region, lat, lon, departures, arrivals, cancelled_departures,
       avg_dep_delay_min, avg_arr_delay_min, passengers, airlines
FROM {FQ}.gold_airport_stats
WHERE departures + arrivals > 0
"""

ITIN_SQL = f"""
SELECT itinerary_id, airline_code, path, legs, is_complete, CAST(trip_date AS STRING) AS trip_date,
       total_distance_km, final_arr_delay_min, min_connection_min, tight_connections, cancelled_legs,
       to_json(leg_details) AS legs_json
FROM {FQ}.gold_itinerary_paths
WHERE legs >= 2
ORDER BY trip_sched_dep_utc DESC
LIMIT {MAX_ITIN}
"""


def http_path():
    p = os.environ.get("DATABRICKS_HTTP_PATH")
    if p:
        return p
    wid = os.environ.get("DATABRICKS_WAREHOUSE_ID")
    if not wid:
        raise RuntimeError("No SQL warehouse configured: add a SQL warehouse resource to the app "
                           "(key 'sql-warehouse') or set DATABRICKS_HTTP_PATH.")
    return f"/sql/1.0/warehouses/{wid}"


def load_query_df(query):
    """Run SQL on the warehouse with the app service principal's OAuth credentials."""
    from databricks import sql
    from databricks.sdk.core import Config
    cfg = Config()
    with sql.connect(server_hostname=cfg.host, http_path=http_path(),
                     credentials_provider=lambda: cfg.authenticate) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            return cur.fetchall_arrow().to_pandas()


def _clean(v):
    """numpy / Decimal / NaN -> plain JSON values."""
    if v is None:
        return None
    if hasattr(v, "item"):                      # numpy scalar
        v = v.item()
    if isinstance(v, float):
        return None if math.isnan(v) else round(v, 3)
    if isinstance(v, (int, bool, str)):
        return v
    try:
        f = float(v)                            # Decimal
        return None if math.isnan(f) else (int(f) if f.is_integer() else round(f, 3))
    except (TypeError, ValueError):
        return str(v)


def _records(df):
    cols = list(df.columns)
    return [{c: _clean(v) for c, v in zip(cols, row)} for row in df.itertuples(index=False, name=None)]


def build_payload(query=load_query_df):
    routes = _records(query(ROUTES_SQL))
    airports = _records(query(AIRPORTS_SQL))
    itins = []
    for r in _records(query(ITIN_SQL)):
        legs = json.loads(r.pop("legs_json") or "[]")
        r["leg"] = [{"o": l.get("origin"), "d": l.get("destination"), "fn": l.get("flight_number"),
                     "st": l.get("status"), "dep": l.get("sched_dep_utc"),
                     "dd": l.get("dep_delay_min"), "ad": l.get("arr_delay_min"),
                     "km": l.get("distance_km"), "cx": l.get("connection_min")} for l in legs]
        itins.append(r)
    dates = [r["first_date"] for r in routes if r.get("first_date")] + \
            [r["last_date"] for r in routes if r.get("last_date")]
    meta = {"source": FQ, "generated_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "date_from": min(dates) if dates else None, "date_to": max(dates) if dates else None,
            "flights": sum(r.get("flights") or 0 for r in routes)}
    return {"meta": meta, "routes": routes, "airports": airports, "itineraries": itins}
