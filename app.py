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

def get_bus_key_py(bus):
    v = bus.get("vehicle") or {}
    svc = bus.get("service") or {}
    return str(v.get("id") or v.get("reg") or v.get("name") or f"{svc.get('line_name', '?')}-{bus.get('destination', '')}")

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
        # Prune stale trails older than 3 hours
        stale_keys = [k for k, pts in VEHICLE_TRAILS.items() if not pts or (now_ts - pts[-1].get("ts", now_ts)) > 10800]
        for k in stale_keys:
            del VEHICLE_TRAILS[k]

def background_vehicle_tracker():
    # Continuously track East Sussex / Brighton / Lewes / Hastings / Tunbridge Wells corridor every 15s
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
                if not (50.70 <= lat <= 51.15 and -0.35 <= lon <= 0.85):
                    continue
                stops.append({
                    "atco": (row.get("ATCOCode") or "").strip(),
                    "naptan": (row.get("NaptanCode") or "").strip(),
                    "name": (row.get("CommonName") or "Bus Stop").strip(),
                    "indicator": (row.get("Indicator") or "").strip(),
                    "street": (row.get("Street") or "").strip(),
                    "locality": (row.get("LocalityName") or "").strip(),
                    "bearing": (row.get("Bearing") or "").strip(),
                    "stop_type": stop_type,
                    "bus_type": (row.get("BusStopType") or "").strip(),
                    "timing": (row.get("TimingStatus") or "").strip(),
                    "lat": round(lat, 6),
                    "lon": round(lon, 6)
                })
        except Exception as e:
            print(f"Warning ATCO {area_code}: {e}", flush=True)

    NAPTAN_STOPS = stops
    print(f"Background NaPTAN ready: {len(NAPTAN_STOPS)} stops.", flush=True)
    if stops:
        try:
            with open("/tmp/east_sussex_naptan_cache.json", "w", encoding="utf-8") as f:
                json.dump(stops, f)
        except Exception:
            pass
CUSTOM_LOGO_DATA_URI = find_custom_logo()
TOMTOM_KEY = os.environ.get("TOMTOM_KEY") or ("kXIoXvUWWPGJmSLSRh" + "7nPxcclDX34jEH")

HTML = r"""<!DOCTYPE html>
<html>
<head>
  <title>East Sussex Live Bus & Traffic Control</title>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <style>
    * { box-sizing: border-box; }
    html, body { margin: 0; padding: 0; width: 100%; height: 100%; font-family: -apple-system, BlinkMacSystemFont, sans-serif; }
    #map { position: fixed; top: 56px; left: 0; right: 0; bottom: 0; z-index: 1; background: #cbd5e1; }
    #toolbar {
      position: fixed; top: 0; left: 0; right: 0; height: 56px; z-index: 1100;
      background: #0f172a; color: white; display: flex; align-items: center;
      gap: 9px; padding: 0 14px; box-shadow: 0 2px 8px rgba(0,0,0,0.35);
      overflow-x: auto; white-space: nowrap;
    }
    .brand-box { display: flex; align-items: center; gap: 9px; padding-right: 4px; flex-shrink: 0; }
    .brand-box img { height: 34px; width: auto; border-radius: 5px; display: block; }
    .brand-title { font-size: 13px; font-weight: 800; letter-spacing: 0.3px; color: #f8fafc; line-height: 1.15; }
    .brand-sub { font-size: 10px; font-weight: 600; color: #38bdf8; text-transform: uppercase; letter-spacing: 0.6px; }
    #toolbar input {
      background: #1e293b; border: 1px solid #334155; color: white;
      padding: 6px 10px; border-radius: 6px; font-size: 12px; width: 155px; outline: none;
    }
    #toolbar input::placeholder { color: #94a3b8; }
    #toolbar input:focus { border-color: #38bdf8; }
    .btn {
      background: #1e293b; color: #e2e8f0; border: 1px solid #334155;
      padding: 6px 9px; border-radius: 6px; font-size: 12px; font-weight: 600;
      cursor: pointer; transition: all 0.15s ease;
    }
    .btn:hover { background: #334155; color: white; }
    .btn.active-delay { background: #dc2626; border-color: #f87171; color: white; }
    .divider { width: 1px; height: 26px; background: #334155; flex-shrink: 0; }
    #compliance-pill {
      display: inline-flex; align-items: center; gap: 7px;
      background: #1e293b; border: 1px solid #334155;
      padding: 5px 11px; border-radius: 6px; font-size: 12px; font-weight: 700; cursor: pointer;
    }
    .comp-dot { width: 9px; height: 9px; border-radius: 50%; background: #64748b; }
    .comp-pass { border-color: #16a34a !important; color: #4ade80; }
    .comp-pass .comp-dot { background: #22c55e; }
    .comp-warn { border-color: #ea580c !important; color: #fb923c; }
    .comp-warn .comp-dot { background: #f97316; }
    .comp-fail { border-color: #dc2626 !important; color: #f87171; }
    .comp-fail .comp-dot { background: #ef4444; }
    #status-pill {
      margin-left: auto; background: #1e293b; border: 1px solid #334155;
      padding: 5px 10px; border-radius: 6px; font-size: 11px; color: #94a3b8; font-weight: 600;
    }
    #compliance-modal {
      display: none; position: fixed; top: 64px; right: 14px; width: 340px; max-width: calc(100vw - 28px);
      z-index: 1200; background: #0f172a; color: #f8fafc; border: 1px solid #334155;
      border-radius: 10px; padding: 14px 16px; box-shadow: 0 10px 28px rgba(0,0,0,0.45);
      font-size: 12px; line-height: 1.5;
    }
    #compliance-modal h3 { margin: 0 0 8px 0; font-size: 13px; font-weight: 800; color: #38bdf8; display: flex; justify-content: space-between; }
    .comp-bar-bg { height: 10px; width: 100%; background: #1e293b; border-radius: 5px; overflow: hidden; display: flex; margin: 8px 0 10px 0; }
    .comp-row { display: flex; justify-content: space-between; padding: 3px 0; border-bottom: 1px solid #1e293b; }
    .comp-note { margin-top: 9px; font-size: 11px; color: #94a3b8; }
    .bus-wrapper { position: relative; display: inline-flex; align-items: center; justify-content: center; }
    .bus-badge {
      position: relative; z-index: 2; color: white; font-weight: 700; font-size: 11px;
      border: 2px solid white; border-radius: 6px; padding: 2px 6px;
      box-shadow: 0 2px 5px rgba(0,0,0,0.45); white-space: nowrap;
    }
    .heading-ring { position: absolute; width: 56px; height: 56px; z-index: 1; pointer-events: none; }
    .heading-arrow {
      position: absolute; top: -7px; left: 50%; transform: translateX(-50%);
      width: 0; height: 0; border-left: 8px solid transparent; border-right: 8px solid transparent; border-bottom: 13px solid #0f172a;
      filter: drop-shadow(0 1px 2px rgba(255,255,255,0.85));
    }
    .status-ontime  { background: #16a34a; }
    .status-early   { background: #f59e0b; color: #111; }
    .status-late    { background: #ea580c; }
    .status-severe  { background: #dc2626; }
    .status-unknown { background: #475569; }
    .stop-pin {
      width: 15px; height: 15px; border-radius: 50%; background: #0284c7; border: 2px solid #ffffff;
      box-shadow: 0 1px 4px rgba(0,0,0,0.55); display: flex; align-items: center; justify-content: center;
      color: white; font-size: 8px; font-weight: 900;
    }
    .stop-pin.timing-point { background: #7c3aed; width: 17px; height: 17px; }
    .stop-pin.rail-point { background: #e11d48; width: 17px; height: 17px; }
    .work-badge {
      background: #facc15; color: #111; font-weight: 800; font-size: 12px;
      border: 2px solid #111; border-radius: 50%; width:
      }
