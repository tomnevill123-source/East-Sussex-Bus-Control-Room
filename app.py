import urllib.request
import urllib.parse
import json
import csv
import io
import os
import time
import sqlite3
import base64
import glob
import threading
import http.server
import socketserver
from datetime import datetime

NAPTAN_STOPS = []
VEHICLE_TRAILS = {}
TRAILS_LOCK = threading.Lock()
MAX_SERVER_TRAIL_POINTS = 120

DB_PATH = os.environ.get("TELEMETRY_DB_PATH") or "/tmp/east_sussex_telemetry.db"
DB_LOCK = threading.Lock()

def get_season_label(dt: datetime) -> str:
    m = dt.month
    if m in (12, 1, 2):
        return "Winter"
    if m in (3, 4, 5):
        return "Spring"
    if m in (6, 7, 8):
        return "Summer"
    return "Autumn"

def init_telemetry_db():
    with DB_LOCK:
        conn = sqlite3.connect(DB_PATH, timeout=30)
        cur = conn.cursor()
        cur.execute("""
            CREATE TABLE IF NOT EXISTS telemetry_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                recorded_at TEXT NOT NULL,
                ts REAL NOT NULL,
                hour_of_day INTEGER NOT NULL,
                day_of_week INTEGER NOT NULL,
                season TEXT NOT NULL,
                total_buses INTEGER NOT NULL,
                tracked_buses INTEGER NOT NULL,
                compliant_buses INTEGER NOT NULL,
                early_buses INTEGER NOT NULL,
                late_buses INTEGER NOT NULL,
                severe_buses INTEGER NOT NULL,
                avg_delay_sec REAL,
                total_roadworks INTEGER NOT NULL,
                total_incident_delay_sec INTEGER NOT NULL
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_snap_ts ON telemetry_snapshots(ts)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_snap_season_hour ON telemetry_snapshots(season, hour_of_day)")
        conn.commit()
        conn.close()

def record_telemetry_snapshot(buses, incidents=None):
    if not isinstance(buses, list):
        return
    now = datetime.now()
    ts = time.time()
    hour = now.hour
    dow = now.weekday()
    season = get_season_label(now)
    iso_now = now.strftime("%Y-%m-%d %H:%M:%S")

    total_buses = 0
    tracked = 0
    compliant = 0
    early = 0
    late = 0
    severe = 0
    delays = []

    for b in buses:
        if not b.get("coordinates"):
            continue
        total_buses += 1
        d = b.get("delay")
        if d is None:
            continue
        tracked += 1
        delays.append(float(d))
        if d < -59:
            early += 1
        elif d <= 359:
            compliant += 1
        elif d <= 600:
            late += 1
        else:
            severe += 1

    avg_delay = round(sum(delays) / len(delays), 1) if delays else None
    inc_list = incidents if isinstance(incidents, list) else []
    total_roadworks = len(inc_list)
    total_inc_delay = 0
    for inc in inc_list:
        props = (inc or {}).get("properties") or {}
        try:
            total_inc_delay += int(props.get("delay") or 0)
        except Exception:
            pass

    with DB_LOCK:
        conn = sqlite3.connect(DB_PATH, timeout=30)
        cur = conn.cursor()
        cur.execute("SELECT ts FROM telemetry_snapshots ORDER BY id DESC LIMIT 1")
        row = cur.fetchone()
        if row and (ts - float(row[0])) < 10.0:
            conn.close()
            return
        cur.execute("""
            INSERT INTO telemetry_snapshots (
                recorded_at, ts, hour_of_day, day_of_week, season,
                total_buses, tracked_buses, compliant_buses, early_buses,
                late_buses, severe_buses, avg_delay_sec,
                total_roadworks, total_incident_delay_sec
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            iso_now, ts, hour, dow, season,
            total_buses, tracked, compliant, early,
            late, severe, avg_delay,
            total_roadworks, total_inc_delay
        ))
        conn.commit()
        conn.close()

def query_telemetry_kpis(season_filter="ALL"):
    init_telemetry_db()
    with DB_LOCK:
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        where_sql = ""
        params = []
        if season_filter in ("Winter", "Spring", "Summer", "Autumn"):
            where_sql = " WHERE season = ?"
            params.append(season_filter)

        cur.execute(
            "SELECT COUNT(*) AS snapshots, MIN(recorded_at) AS first_seen, MAX(recorded_at) AS last_seen, "
            "AVG(total_buses) AS avg_buses, MAX(total_buses) AS peak_buses, "
            "AVG(avg_delay_sec) AS avg_delay_sec, SUM(compliant_buses) AS sum_compliant, "
            "SUM(tracked_buses) AS sum_tracked, AVG(total_roadworks) AS avg_roadworks, "
            "MAX(total_roadworks) AS peak_roadworks FROM telemetry_snapshots" + where_sql,
            params
        )
        summary_row = dict(cur.fetchone())

        cur.execute(
            "SELECT hour_of_day, COUNT(*) AS samples, AVG(total_buses) AS avg_buses, "
            "AVG(avg_delay_sec) AS avg_delay_sec, SUM(compliant_buses) AS sum_compliant, "
            "SUM(tracked_buses) AS sum_tracked, AVG(total_roadworks) AS avg_roadworks "
            "FROM telemetry_snapshots" + where_sql + " GROUP BY hour_of_day ORDER BY hour_of_day ASC",
            params
        )
        hourly_rows = [dict(r) for r in cur.fetchall()]

        cur.execute(
            "SELECT season, COUNT(*) AS samples, AVG(total_buses) AS avg_buses, "
            "AVG(avg_delay_sec) AS avg_delay_sec, SUM(compliant_buses) AS sum_compliant, "
            "SUM(tracked_buses) AS sum_tracked, AVG(total_roadworks) AS avg_roadworks "
            "FROM telemetry_snapshots GROUP BY season"
        )
        seasonal_rows = [dict(r) for r in cur.fetchall()]

        cur.execute(
            "SELECT recorded_at, total_buses, avg_delay_sec, compliant_buses, tracked_buses, total_roadworks "
            "FROM telemetry_snapshots" + where_sql + " ORDER BY id DESC LIMIT 30",
            params
        )
        recent_rows = [dict(r) for r in reversed(cur.fetchall())]
        conn.close()

    tracked_sum = summary_row.get("sum_tracked") or 0
    comp_sum = summary_row.get("sum_compliant") or 0
    doc14_pct = round((comp_sum / tracked_sum) * 100, 1) if tracked_sum > 0 else None

    hourly_map = {int(r["hour_of_day"]): r for r in hourly_rows}
    hourly_series = []
    for h in range(24):
        r = hourly_map.get(h)
        h_tracked = (r.get("sum_tracked") or 0) if r else 0
        h_comp = (r.get("sum_compliant") or 0) if r else 0
        hourly_series.append({
            "hour": f"{h:02d}:00",
            "samples": r["samples"] if r else 0,
            "avg_buses": round(r["avg_buses"], 1) if r and r["avg_buses"] is not None else 0,
            "avg_delay_min": round((r["avg_delay_sec"] or 0) / 60.0, 2) if r and r["avg_delay_sec"] is not None else 0,
            "doc14_pct": round((h_comp / h_tracked) * 100, 1) if h_tracked > 0 else None,
            "avg_roadworks": round(r["avg_roadworks"], 2) if r and r["avg_roadworks"] is not None else 0
        })

    seasonal_order = ["Spring", "Summer", "Autumn", "Winter"]
    season_map = {r["season"]: r for r in seasonal_rows}
    seasonal_series = []
    for s in seasonal_order:
        r = season_map.get(s)
        s_tracked = (r.get("sum_tracked") or 0) if r else 0
        s_comp = (r.get("sum_compliant") or 0) if r else 0
        seasonal_series.append({
            "season": s,
            "samples": r["samples"] if r else 0,
            "avg_buses": round(r["avg_buses"], 1) if r and r["avg_buses"] is not None else 0,
            "avg_delay_min": round((r["avg_delay_sec"] or 0) / 60.0, 2) if r and r["avg_delay_sec"] is not None else 0,
            "doc14_pct": round((s_comp / s_tracked) * 100, 1) if s_tracked > 0 else None,
            "avg_roadworks": round(r["avg_roadworks"], 2) if r and r["avg_roadworks"] is not None else 0
        })

    return {
        "season_filter": season_filter,
        "snapshots": summary_row.get("snapshots") or 0,
        "first_seen": summary_row.get("first_seen"),
        "last_seen": summary_row.get("last_seen"),
        "avg_buses": round(summary_row["avg_buses"], 1) if summary_row.get("avg_buses") is not None else 0,
        "peak_buses": summary_row.get("peak_buses") or 0,
        "avg_delay_min": round((summary_row["avg_delay_sec"] or 0) / 60.0, 2) if summary_row.get("avg_delay_sec") is not None else 0,
        "doc14_pct": doc14_pct,
        "avg_roadworks": round(summary_row["avg_roadworks"], 2) if summary_row.get("avg_roadworks") is not None else 0,
        "peak_roadworks": summary_row.get("peak_roadworks") or 0,
        "hourly": hourly_series,
        "seasonal": seasonal_series,
        "recent": recent_rows
    }

def get_bus_key_py(bus):
    v = bus.get("vehicle") or {}
    svc = bus.get("service") or {}
    return str(v.get("id") or v.get("reg") or v.get("name") or f"{svc.get('line_name', '?')}-{bus.get('destination', '')}")

def record_vehicles_batch(buses):
    if not isinstance(buses, list):
        return
    now_str = datetime.now().strftime("%H:%M:%S")
    now_ts = time.time()
    with TRAILS_LOCK:
        for bus in buses:
            coords = bus.get("coordinates")
            if not coords or len(coords) < 2:
                continue
            lon, lat = coords[0], coords[1]
            key = get_bus_key_py(bus)
            pts = VEHICLE_TRAILS.setdefault(key, [])
            if not pts or abs(pts[-1]["lat"] - lat) > 0.00003 or abs(pts[-1]["lon"] - lon) > 0.00003:
                pts.append({
                    "lat": lat,
                    "lon": lon,
                    "time": now_str,
                    "ts": now_ts,
                    "delay": bus.get("delay")
                })
                if len(pts) > MAX_SERVER_TRAIL_POINTS:
                    del pts[:-MAX_SERVER_TRAIL_POINTS]
            else:
                pts[-1]["ts"] = now_ts
        stale_keys = [k for k, pts in VEHICLE_TRAILS.items() if not pts or (now_ts - pts[-1].get("ts", now_ts)) > 10800]
        for k in stale_keys:
            del VEHICLE_TRAILS[k]

def background_vehicle_tracker():
    corridor_url = "https://bustimes.org/vehicles.json?ymax=51.15&ymin=50.72&xmax=0.85&xmin=-0.30"
    while True:
        try:
            req = urllib.request.Request(corridor_url, headers={"User-Agent": "Mozilla/5.0"})
            raw = urllib.request.urlopen(req, timeout=15).read()
            buses = json.loads(raw.decode("utf-8"))
            record_vehicles_batch(buses)
            record_telemetry_snapshot(buses)
        except Exception:
            pass
        time.sleep(15)

def find_custom_logo():
    base_dir = os.path.dirname(os.path.abspath(__file__))
    for ext in ("png", "jpg", "jpeg", "svg", "webp", "PNG", "JPG", "JPEG", "SVG"):
        matches = glob.glob(os.path.join(base_dir, f"logo*.{ext}"))
        if matches:
            path = matches[0]
            mime = "image/svg+xml" if ext.lower() == "svg" else f"image/{ext.lower().replace('jpg', 'jpeg')}"
            with open(path, "rb") as f:
                b64 = base64.b64encode(f.read()).decode("ascii")
            return f"data:{mime};base64,{b64}"
    return ""

def load_official_naptan_stops():
    global NAPTAN_STOPS
    base_dir = os.path.dirname(os.path.abspath(__file__))
    for path in (os.path.join(base_dir, "east_sussex_naptan_cache.json"), "/tmp/east_sussex_naptan_cache.json"):
        if os.path.exists(path) and os.path.getsize(path) > 10000:
            try:
                with open(path, "r", encoding="utf-8") as f:
                    NAPTAN_STOPS = json.load(f)
                print(f"Loaded {len(NAPTAN_STOPS)} stops from cache.", flush=True)
                return
            except Exception:
                pass

    print("Downloading DfT NaPTAN stops in background...", flush=True)
    stops = []
    for area_code in ("140", "149", "910"):
        try:
            url = f"https://naptan.api.dft.gov.uk/v1/access-nodes?atcoAreaCodes={area_code}&dataFormat=csv"
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            raw_csv = urllib.request.urlopen(req, timeout=45).read().decode("utf-8-sig", errors="replace")
            reader = csv.DictReader(io.StringIO(raw_csv))
            for row in reader:
                if (row.get("Status") or "active").strip().lower() in ("del", "deleted", "inactive"):
                    continue
                stop_type = (row.get("StopType") or "").strip()
                if stop_type and stop_type not in ("BCT", "BCS", "BCQ", "BST", "RRL", "RSE", "RLY"):
                    continue
                try:
                    lat = float(row.get("Latitude") or 0)
                    lon = float(row.get("Longitude") or 0)
                except ValueError:
                    continue
