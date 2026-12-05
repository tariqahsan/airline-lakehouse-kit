#!/usr/bin/env python3
"""
generate_mock_flights.py  -  Mock airline data for the bronze / silver / gold lab

Writes three CSV files (all values are fictional except the airport locations):

  airports.csv          ~40 real airports: iata, name, city, country, region, lat, lon, timezone
  flights_batch1.csv    flight legs for the first part of the month
  flights_batch2.csv    flight legs for the rest of the month, PLUS late status corrections
                        for some batch-1 flights (same flight_id, newer record_updated_utc)

One row = one flight leg. Legs that belong to the same trip share an itinerary_id and are
numbered by leg_seq (JFK -> LHR -> DXB is one itinerary with 2 legs). This gives the map
multi-hop "flow paths", like the Flow Path Explorer.

The data is deliberately a little dirty so the SILVER notebook has something to clean:
  * airport codes in lower case or with spaces            (" jfk")
  * a second timestamp format                              ("11/05/2026 14:30")
  * missing / garbage timestamps                           ("N/A", "")
  * exact duplicate rows and status corrections            (same flight_id twice)
  * passengers < 0 or > seats, unknown airport "XXX", origin == destination

Usage:  python generate_mock_flights.py [--out .] [--seed 42] [--trips-per-day 140]
"""
import argparse
import csv
import math
import random
from collections import deque
from datetime import datetime, timedelta
from pathlib import Path

# ── Airports (real locations) ─────────────────────────────────────────────────
AIRPORTS = [
    # iata, name, city, country, region, lat, lon, tz
    ("JFK", "John F. Kennedy Intl", "New York", "United States", "North America", 40.6413, -73.7781, "America/New_York"),
    ("IAD", "Washington Dulles Intl", "Washington", "United States", "North America", 38.9531, -77.4565, "America/New_York"),
    ("ATL", "Hartsfield-Jackson Atlanta Intl", "Atlanta", "United States", "North America", 33.6407, -84.4277, "America/New_York"),
    ("ORD", "O'Hare Intl", "Chicago", "United States", "North America", 41.9742, -87.9073, "America/Chicago"),
    ("DFW", "Dallas/Fort Worth Intl", "Dallas", "United States", "North America", 32.8998, -97.0403, "America/Chicago"),
    ("DEN", "Denver Intl", "Denver", "United States", "North America", 39.8561, -104.6737, "America/Denver"),
    ("LAX", "Los Angeles Intl", "Los Angeles", "United States", "North America", 33.9416, -118.4085, "America/Los_Angeles"),
    ("SFO", "San Francisco Intl", "San Francisco", "United States", "North America", 37.6213, -122.3790, "America/Los_Angeles"),
    ("SEA", "Seattle-Tacoma Intl", "Seattle", "United States", "North America", 47.4502, -122.3088, "America/Los_Angeles"),
    ("MIA", "Miami Intl", "Miami", "United States", "North America", 25.7959, -80.2870, "America/New_York"),
    ("YYZ", "Toronto Pearson Intl", "Toronto", "Canada", "North America", 43.6777, -79.6248, "America/Toronto"),
    ("MEX", "Mexico City Intl", "Mexico City", "Mexico", "Latin America", 19.4361, -99.0719, "America/Mexico_City"),
    ("GRU", "Sao Paulo/Guarulhos Intl", "Sao Paulo", "Brazil", "Latin America", -23.4356, -46.4731, "America/Sao_Paulo"),
    ("BOG", "El Dorado Intl", "Bogota", "Colombia", "Latin America", 4.7016, -74.1469, "America/Bogota"),
    ("SCL", "Arturo Merino Benitez Intl", "Santiago", "Chile", "Latin America", -33.3930, -70.7858, "America/Santiago"),
    ("LHR", "London Heathrow", "London", "United Kingdom", "Europe", 51.4700, -0.4543, "Europe/London"),
    ("CDG", "Paris Charles de Gaulle", "Paris", "France", "Europe", 49.0097, 2.5479, "Europe/Paris"),
    ("FRA", "Frankfurt am Main", "Frankfurt", "Germany", "Europe", 50.0379, 8.5622, "Europe/Berlin"),
    ("AMS", "Amsterdam Schiphol", "Amsterdam", "Netherlands", "Europe", 52.3105, 4.7683, "Europe/Amsterdam"),
    ("MAD", "Adolfo Suarez Madrid-Barajas", "Madrid", "Spain", "Europe", 40.4983, -3.5676, "Europe/Madrid"),
    ("FCO", "Rome Fiumicino", "Rome", "Italy", "Europe", 41.8003, 12.2389, "Europe/Rome"),
    ("IST", "Istanbul Airport", "Istanbul", "Turkey", "Europe", 41.2753, 28.7519, "Europe/Istanbul"),
    ("DXB", "Dubai Intl", "Dubai", "United Arab Emirates", "Middle East", 25.2532, 55.3657, "Asia/Dubai"),
    ("DOH", "Hamad Intl", "Doha", "Qatar", "Middle East", 25.2731, 51.6081, "Asia/Qatar"),
    ("RUH", "King Khalid Intl", "Riyadh", "Saudi Arabia", "Middle East", 24.9578, 46.6989, "Asia/Riyadh"),
    ("CAI", "Cairo Intl", "Cairo", "Egypt", "Africa", 30.1219, 31.4056, "Africa/Cairo"),
    ("ADD", "Addis Ababa Bole Intl", "Addis Ababa", "Ethiopia", "Africa", 8.9779, 38.7993, "Africa/Addis_Ababa"),
    ("NBO", "Jomo Kenyatta Intl", "Nairobi", "Kenya", "Africa", -1.3192, 36.9278, "Africa/Nairobi"),
    ("LOS", "Murtala Muhammed Intl", "Lagos", "Nigeria", "Africa", 6.5774, 3.3212, "Africa/Lagos"),
    ("JNB", "O.R. Tambo Intl", "Johannesburg", "South Africa", "Africa", -26.1367, 28.2411, "Africa/Johannesburg"),
    ("BJL", "Banjul Intl", "Banjul", "Gambia", "Africa", 13.3380, -16.6522, "Africa/Banjul"),
    ("DEL", "Indira Gandhi Intl", "Delhi", "India", "Asia", 28.5562, 77.1000, "Asia/Kolkata"),
    ("BOM", "Chhatrapati Shivaji Maharaj Intl", "Mumbai", "India", "Asia", 19.0896, 72.8656, "Asia/Kolkata"),
    ("DAC", "Hazrat Shahjalal Intl", "Dhaka", "Bangladesh", "Asia", 23.8433, 90.3978, "Asia/Dhaka"),
    ("SIN", "Singapore Changi", "Singapore", "Singapore", "Asia", 1.3644, 103.9915, "Asia/Singapore"),
    ("HKG", "Hong Kong Intl", "Hong Kong", "China", "Asia", 22.3080, 113.9185, "Asia/Hong_Kong"),
    ("NRT", "Narita Intl", "Tokyo", "Japan", "Asia", 35.7720, 140.3929, "Asia/Tokyo"),
    ("ICN", "Incheon Intl", "Seoul", "South Korea", "Asia", 37.4602, 126.4407, "Asia/Seoul"),
    ("SYD", "Sydney Kingsford Smith", "Sydney", "Australia", "Oceania", -33.9399, 151.1753, "Australia/Sydney"),
    ("AKL", "Auckland Airport", "Auckland", "New Zealand", "Oceania", -37.0082, 174.7850, "Pacific/Auckland"),
]
AP = {a[0]: a for a in AIRPORTS}

# Hubs where weather / congestion adds delay (minutes added to the mean delay)
DELAY_PRONE = {"ORD": 18, "JFK": 14, "LHR": 12, "CDG": 9, "ATL": 8, "DEL": 15, "LOS": 20, "BOG": 10}

# ── Fictional airlines: hubs + spokes. Every hub links to every other hub. ───
AIRLINES = {
    "SKY": {"name": "Skyline Air", "hubs": ["JFK", "ORD", "LAX"],
            "spokes": ["IAD", "ATL", "DFW", "DEN", "SFO", "SEA", "MIA", "YYZ", "MEX", "LHR", "NRT", "GRU"]},
    "ATG": {"name": "Atlas Global", "hubs": ["LHR", "FRA"],
            "spokes": ["JFK", "IAD", "CDG", "AMS", "MAD", "FCO", "IST", "CAI", "LOS", "JNB", "DEL", "SIN", "BJL"]},
    "CRP": {"name": "Coral Pacific", "hubs": ["SIN", "HKG"],
            "spokes": ["NRT", "ICN", "SYD", "AKL", "DEL", "BOM", "DAC", "DXB", "SFO", "LAX"]},
    "SHJ": {"name": "Sahara Jet", "hubs": ["DXB", "DOH"],
            "spokes": ["RUH", "CAI", "ADD", "NBO", "LOS", "JNB", "DEL", "BOM", "DAC", "LHR", "CDG", "IST", "SIN", "JFK"]},
    "AND": {"name": "Andes Connect", "hubs": ["BOG", "MIA"],
            "spokes": ["GRU", "SCL", "MEX", "ATL", "JFK", "MAD", "DFW"]},
}
AIRCRAFT = [("A320", 180), ("B737-800", 189), ("A321neo", 220), ("B787-9", 296),
            ("A350-900", 325), ("B777-300ER", 396)]

FIELDS = ["flight_id", "itinerary_id", "leg_seq", "airline_code", "airline_name", "flight_number",
          "origin", "destination", "sched_dep_utc", "sched_arr_utc", "actual_dep_utc", "actual_arr_utc",
          "status", "aircraft_type", "seats", "passengers", "record_updated_utc"]
TS = "%Y-%m-%d %H:%M:%S"


def haversine_km(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (AP[a][5], AP[a][6], AP[b][5], AP[b][6]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def build_graph():
    """Hubs are fully linked to each other; each spoke links to its nearest hub (every
    third spoke also to its 2nd-nearest). Spoke -> spoke trips therefore need 2-3 legs."""
    g = {}
    for code, al in AIRLINES.items():
        edges = {}
        hubs = al["hubs"]

        def link(a, b):
            edges.setdefault(a, set()).add(b)
            edges.setdefault(b, set()).add(a)

        for i, h in enumerate(hubs):
            for h2 in hubs[i + 1:]:
                link(h, h2)
        for j, s in enumerate(al["spokes"]):
            near = sorted(hubs, key=lambda h: haversine_km(s, h))
            link(s, near[0])
            if j % 3 == 0 and len(near) > 1:
                link(s, near[1])
        g[code] = edges
    return g


def shortest_path(edges, a, b):
    prev, q = {a: None}, deque([a])
    while q:
        n = q.popleft()
        if n == b:
            break
        for m in sorted(edges.get(n, ())):
            if m not in prev:
                prev[m] = n
                q.append(m)
    if b not in prev:
        return None
    path, n = [], b
    while n is not None:
        path.append(n)
        n = prev[n]
    return path[::-1]


def pick_aircraft(km, rnd):
    if km < 2500:
        return rnd.choice(AIRCRAFT[:3])
    if km < 7000:
        return rnd.choice(AIRCRAFT[2:5])
    return rnd.choice(AIRCRAFT[3:])


def gen_rows(rnd, start, days, trips_per_day, graph, flight_seq, itin_seq):
    rows = []
    for d in range(days):
        day = start + timedelta(days=d)
        for _ in range(trips_per_day):
            code = rnd.choice(list(AIRLINES))
            al, edges = AIRLINES[code], graph[code]
            nodes = sorted(edges)
            a, b = rnd.sample(nodes, 2)
            path = shortest_path(edges, a, b)
            if not path or len(path) > 4:
                continue
            itin_seq[0] += 1
            itin = f"IT{itin_seq[0]:06d}"
            t = day + timedelta(hours=rnd.randint(0, 22), minutes=rnd.choice([0, 15, 30, 45]))
            prev_arr_actual = None
            for i in range(len(path) - 1):
                o, de = path[i], path[i + 1]
                km = haversine_km(o, de)
                block = timedelta(minutes=int(30 + km / 820 * 60))
                ac, seats = pick_aircraft(km, rnd)
                sdep = t
                sarr = sdep + block
                mean_delay = 6 + DELAY_PRONE.get(o, 0) + DELAY_PRONE.get(de, 0) / 2
                dep_delay = max(-8, int(rnd.expovariate(1 / mean_delay)) - 5)
                # a late inbound leg pushes the next leg back
                if prev_arr_actual is not None and prev_arr_actual + timedelta(minutes=35) > sdep + timedelta(minutes=dep_delay):
                    dep_delay = int((prev_arr_actual + timedelta(minutes=35) - sdep).total_seconds() // 60)
                arr_delay = dep_delay + rnd.randint(-15, 12)
                status = "LANDED"
                adep, aarr = sdep + timedelta(minutes=dep_delay), sarr + timedelta(minutes=arr_delay)
                r = rnd.random()
                if r < 0.02:
                    status, adep, aarr = "CANCELLED", None, None
                elif r < 0.027:
                    status, aarr = "DIVERTED", None
                flight_seq[0] += 1
                pax = 0 if status == "CANCELLED" else int(seats * rnd.uniform(0.55, 0.99))
                upd = (aarr or adep or sdep) + timedelta(minutes=rnd.randint(5, 60))
                rows.append({
                    "flight_id": f"FL{flight_seq[0]:07d}", "itinerary_id": itin, "leg_seq": i + 1,
                    "airline_code": code, "airline_name": al["name"],
                    "flight_number": f"{code}{rnd.randint(100, 9899)}",
                    "origin": o, "destination": de,
                    "sched_dep_utc": sdep.strftime(TS), "sched_arr_utc": sarr.strftime(TS),
                    "actual_dep_utc": adep.strftime(TS) if adep else "",
                    "actual_arr_utc": aarr.strftime(TS) if aarr else "",
                    "status": status, "aircraft_type": ac, "seats": seats, "passengers": pax,
                    "record_updated_utc": upd.strftime(TS),
                })
                prev_arr_actual = aarr or sarr
                t = sarr + timedelta(minutes=rnd.randint(60, 150))     # connection time
    return rows


def make_dirty(rows, rnd, rate=0.03):
    """Inject the data-quality problems the silver layer has to fix."""
    out = []
    for r in rows:
        r = dict(r)
        x = rnd.random()
        if x < rate * 0.30:
            r["origin"] = " " + r["origin"].lower()                       # fixable: trim/upper
        elif x < rate * 0.55:
            dt = datetime.strptime(r["sched_dep_utc"], TS)                # fixable: 2nd format
            r["sched_dep_utc"] = dt.strftime("%m/%d/%Y %H:%M")
        elif x < rate * 0.65:
            r["sched_dep_utc"] = rnd.choice(["N/A", ""])                  # reject: no sched dep
        elif x < rate * 0.75:
            r["passengers"] = rnd.choice([-5, int(r["seats"]) + 40])      # reject: bad passengers
        elif x < rate * 0.83:
            r["destination"] = "XXX"                                      # reject: unknown airport
        elif x < rate * 0.88:
            r["destination"] = r["origin"]                                # reject: origin == dest
        out.append(r)
        if rnd.random() < rate * 0.4:
            out.append(dict(r))                                           # exact duplicate
    return out


def corrections(rows, rnd, n):
    """Late status corrections that arrive in batch 2 for batch-1 flights."""
    fixes = []
    for r in rnd.sample([r for r in rows if r["status"] == "LANDED"], n):
        c = dict(r)
        c["status"] = "DIVERTED" if rnd.random() < 0.3 else "LANDED"
        if c["status"] == "DIVERTED":
            c["actual_arr_utc"] = ""
        else:                                                             # corrected arrival time
            aarr = datetime.strptime(r["actual_arr_utc"], TS) + timedelta(minutes=rnd.randint(10, 45))
            c["actual_arr_utc"] = aarr.strftime(TS)
        upd = datetime.strptime(r["record_updated_utc"], TS) + timedelta(days=rnd.randint(1, 3))
        c["record_updated_utc"] = upd.strftime(TS)
        fixes.append(c)
    return fixes


def write_csv(path, fields, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default=".")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--trips-per-day", type=int, default=140)
    ap.add_argument("--start", default="2026-11-01")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--split-day", type=int, default=20, help="days in batch 1; the rest go to batch 2")
    a = ap.parse_args()

    rnd = random.Random(a.seed)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    graph = build_graph()
    start = datetime.strptime(a.start, "%Y-%m-%d")
    fseq, iseq = [0], [0]
    b1 = gen_rows(rnd, start, a.split_day, a.trips_per_day, graph, fseq, iseq)
    b2 = gen_rows(rnd, start + timedelta(days=a.split_day), a.days - a.split_day,
                  a.trips_per_day, graph, fseq, iseq)
    fixes = corrections(b1, rnd, max(20, len(b1) // 100))
    b1d, b2d = make_dirty(b1, rnd), make_dirty(b2, rnd) + fixes
    rnd.shuffle(b2d)

    write_csv(out / "airports.csv", ["iata", "name", "city", "country", "region", "lat", "lon", "timezone"],
              [dict(zip(["iata", "name", "city", "country", "region", "lat", "lon", "timezone"], x)) for x in AIRPORTS])
    write_csv(out / "flights_batch1.csv", FIELDS, b1d)
    write_csv(out / "flights_batch2.csv", FIELDS, b2d)
    print(f"airports.csv        {len(AIRPORTS)} airports")
    print(f"flights_batch1.csv  {len(b1d)} rows ({len(b1)} clean legs + dirty rows / duplicates)")
    print(f"flights_batch2.csv  {len(b2d)} rows ({len(b2)} clean legs + {len(fixes)} corrections + dirty rows)")


if __name__ == "__main__":
    main()
