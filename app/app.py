import json
import os
import time
import traceback

from flask import Flask, Response

import flight_map as fm

HERE = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__, static_folder=os.path.join(HERE, "static"))
TTL = int(os.environ.get("CACHE_TTL_SECONDS", "300"))
LOCAL_PAYLOAD = os.environ.get("LOCAL_PAYLOAD")     # offline demo: path to a saved /api/data JSON
_cache = {"json": None, "ts": 0.0}


def data_json():
    now = time.time()
    if _cache["json"] is None or now - _cache["ts"] > TTL:
        if LOCAL_PAYLOAD:
            with open(LOCAL_PAYLOAD, encoding="utf-8") as f:
                _cache["json"] = f.read()
        else:
            _cache["json"] = json.dumps(fm.build_payload(), separators=(",", ":"), default=str)
        _cache["ts"] = now
    return _cache["json"]


BASEMAP_URL = os.environ.get(
    "BASEMAP_URL", "https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png")


@app.route("/")
def index():
    with open(os.path.join(app.static_folder, "index.html"), encoding="utf-8") as f:
        html = f.read()
    # json.dumps makes it a safe JavaScript string literal
    return Response(html.replace("__BASEMAP_URL__", json.dumps(BASEMAP_URL)), mimetype="text/html")


@app.route("/api/data")
def api_data():
    try:
        return Response(data_json(), mimetype="application/json")
    except Exception as e:
        return Response(json.dumps({"error": str(e), "trace": traceback.format_exc()}),
                        mimetype="application/json", status=500)


@app.route("/api/refresh")
def api_refresh():
    _cache["json"] = None
    return api_data()


@app.route("/healthz")
def healthz():
    return "ok"


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("DATABRICKS_APP_PORT", "8000")))
