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
GEOCODE_CACHE = {}
GEOCODE_LOCK = threading.Lock()
LAST_NOMINATIM_TS = 0.0
VEHICLE_TRAILS = {}
TRAILS_LOCK = threading.Lock()
MAX_SERVER_TRAIL_POINTS = 120
ANALYTICS_DB_PATH = os.environ.get("ANALYTICS_DB_PATH", "/tmp/east_sussex_analytics.db")
ANALYTICS_DB_LOCK = threading.Lock()
ANALYTICS_DB_INITIALIZED = False

def get_analytics_conn():
    conn = sqlite3.connect(ANALYTICS_DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_analytics_db():
    global ANALYTICS_DB_INITIALIZED
    if ANALYTICS_DB_INITIALIZED:
        return
    with ANALYTICS_DB_LOCK:
        if ANALYTICS_DB_INITIALIZED:
            return
        conn = get_analytics_conn()
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS telemetry_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                recorded_at TEXT NOT NULL,
                ts REAL NOT NULL,
                season TEXT NOT NULL,
                day_type TEXT NOT NULL,
                hour_of_day INTEGER NOT NULL,
                month_num INTEGER NOT NULL,
                total_buses INTEGER NOT NULL,
                tracked_buses INTEGER NOT NULL,
                compliant_buses INTEGER NOT NULL,
                early_buses INTEGER NOT NULL,
                late_buses INTEGER NOT NULL,
                severe_buses INTEGER NOT NULL,
                avg_delay_sec REAL,
                doc14_pct REAL,
                traffic_congestion_pct REAL,
                active_incidents INTEGER DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_snapshots_season_hour
                ON telemetry_snapshots(season, hour_of_day);
            CREATE INDEX IF NOT EXISTS idx_snapshots_ts
                ON telemetry_snapshots(ts);

            CREATE TABLE IF NOT EXISTS vehicle_trip_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                service_date TEXT NOT NULL,
                vehicle_key TEXT NOT NULL,
                vehicle_id TEXT,
                fleet_name TEXT,
                reg TEXT,
                operator_name TEXT,
                line_name TEXT,
                destination TEXT,
                block_ref TEXT,
                journey_ref TEXT,
                aimed_dep TEXT,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                first_ts REAL NOT NULL,
                last_ts REAL NOT NULL,
                last_lat REAL,
                last_lon REAL,
                max_delay_sec REAL,
                last_delay_sec REAL,
                pings INTEGER DEFAULT 1
            );
            CREATE INDEX IF NOT EXISTS idx_vth_date_veh
                ON vehicle_trip_history(service_date, vehicle_key);

            CREATE TABLE IF NOT EXISTS control_shift_notes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                ts REAL NOT NULL,
                category TEXT NOT NULL,
                route_or_stop TEXT,
                note_text TEXT NOT NULL,
                resolved INTEGER DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS replay_frames (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                service_date TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                ts REAL NOT NULL,
                buses_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_replay_date_ts
                ON replay_frames(service_date, ts);
        """)
        conn.commit()
        conn.close()
        ANALYTICS_DB_INITIALIZED = True

def get_uk_season(dt):
    m = dt.month
    if m in (3, 4, 5):
        return "Spring"
    if m in (6, 7, 8):
        return "Summer"
    if m in (9, 10, 11):
        return "Autumn"
    return "Winter"

def sample_corridor_congestion():
    if not TOMTOM_KEY:
        return None, 0
    probe_points = [
        (50.7685, 0.2845),  # Eastbourne Town Centre
        (50.8195, 0.2445),  # Polegate A27 / A22
        (50.8620, 0.2565),  # Hailsham High St / A22
        (50.8715, 0.0115),  # Lewes Station / A26
    ]
    ratios = []
    for lat, lon in probe_points:
        try:
            url = (
                f"https://api.tomtom.com/traffic/services/4/flowSegmentData/relative0/10/json"
                f"?point={lat},{lon}&key={TOMTOM_KEY}"
            )
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            data = json.loads(urllib.request.urlopen(req, timeout=6).read().decode("utf-8"))
            seg = data.get("flowSegmentData") or {}
            cur = float(seg.get("currentSpeed") or 0)
            ff = float(seg.get("freeFlowSpeed") or 0)
            if ff > 0 and cur > 0:
                congestion = max(0.0, min(100.0, (1.0 - (cur / ff)) * 100.0))
                ratios.append(congestion)
        except Exception:
            pass

    incidents_count = 0
    try:
        inc_url = (
            f"https://api.tomtom.com/traffic/services/5/incidentDetails"
            f"?key={TOMTOM_KEY}&bbox=-0.15,50.73,0.45,50.95"
        )
        req = urllib.request.Request(inc_url, headers={"User-Agent": "Mozilla/5.0"})
        inc_data = json.loads(urllib.request.urlopen(req, timeout=6).read().decode("utf-8"))
        incidents_count = len(inc_data.get("incidents") or [])
    except Exception:
        pass

    avg_cong = round(sum(ratios) / len(ratios), 1) if ratios else None
    return avg_cong, incidents_count

def _matches_kpi_scope(bus):
    """
    KPI tracking scope:
    - Stagecoach South East (Eastbourne depot)
    - Brighton & Hove routes 12 and 28
    - Metrobus route 500
    """
    svc = bus.get("service") or {}
    veh = bus.get("vehicle") or {}
    line = str(svc.get("line_name") or "").strip().upper()

    op_parts = []
    for candidate in (bus.get("operator"), svc.get("operator"), veh.get("operator"), bus.get("operator_name")):
        if isinstance(candidate, dict):
            op_parts.extend(str(v) for v in candidate.values() if v)
        elif candidate:
            op_parts.append(str(candidate))
    op_text = " ".join(op_parts).lower()

    depot_parts = []
    for candidate in (bus.get("depot"), veh.get("depot"), svc.get("depot")):
        if isinstance(candidate, dict):
            depot_parts.extend(str(v) for v in candidate.values() if v)
        elif candidate:
            depot_parts.append(str(candidate))
    depot_text = " ".join(depot_parts).lower()

    is_stagecoach_eastbourne = (
        ("stagecoach" in op_text)
        and ("eastbourne" in depot_text or "eastbourne" in op_text)
    )
    is_bh_12_28 = (
        line in ("12", "28")
        and ("brighton" in op_text or "hove" in op_text or "b&h" in op_text)
    )
    is_metrobus_500 = (
        line == "500"
        and ("metrobus" in op_text or "metro" in op_text)
    )
    return is_stagecoach_eastbourne or is_bh_12_28 or is_metrobus_500


def record_telemetry_snapshot(buses):
    init_analytics_db()
    if not isinstance(buses, list) or not buses:
        return
    kpi_buses = [b for b in buses if _matches_kpi_scope(b)]
    if not kpi_buses:
        return

    now = datetime.now()
    now_ts = time.time()

    with ANALYTICS_DB_LOCK:
        conn = get_analytics_conn()
        last_row = conn.execute(
            "SELECT ts FROM telemetry_snapshots ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if last_row and (now_ts - float(last_row["ts"])) < 55:
            conn.close()
            return

        total = len(kpi_buses)
        compliant = early = late = severe = 0
        delays = []
        for b in kpi_buses:
            d = b.get("delay")
            if d is None:
                continue
            delays.append(float(d))
            if d < -59:
                early += 1
            elif d <= 359:
                compliant += 1
            elif d <= 600:
                late += 1
            else:
                severe += 1

        tracked = compliant + early + late + severe
        avg_delay = round(sum(delays) / len(delays), 1) if delays else None
        doc14 = round((compliant / tracked) * 100.0, 1) if tracked > 0 else None
        cong_pct, inc_count = sample_corridor_congestion()

        conn.execute(
            """
            INSERT INTO telemetry_snapshots (
                recorded_at, ts, season, day_type, hour_of_day, month_num,
                total_buses, tracked_buses, compliant_buses, early_buses,
                late_buses, severe_buses, avg_delay_sec, doc14_pct,
                traffic_congestion_pct, active_incidents
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                now.strftime("%Y-%m-%d %H:%M:%S"),
                now_ts,
                get_uk_season(now),
                "Weekend" if now.weekday() >= 5 else "Weekday",
                now.hour,
                now.month,
                total,
                tracked,
                compliant,
                early,
                late,
                severe,
                avg_delay,
                doc14,
                cong_pct,
                inc_count,
            ),
        )
        conn.commit()
        conn.close()

def get_analytics_payload(season="ALL", day_type="ALL"):
    init_analytics_db()
    where = []
    params = []
    if season and season != "ALL":
        where.append("season = ?")
        params.append(season)
    if day_type and day_type != "ALL":
        where.append("day_type = ?")
        params.append(day_type)

    where_sql = ("WHERE " + " AND ".join(where)) if where else ""
    conn = get_analytics_conn()
    summary = conn.execute(
        f"""
        SELECT
            COUNT(*) AS samples,
            ROUND(AVG(doc14_pct), 1) AS avg_doc14,
            ROUND(AVG(avg_delay_sec) / 60.0, 2) AS avg_delay_mins,
            ROUND(AVG(traffic_congestion_pct), 1) AS avg_congestion,
            ROUND(AVG(total_buses), 1) AS avg_active_buses,
            MIN(recorded_at) AS first_sample,
            MAX(recorded_at) AS last_sample
        FROM telemetry_snapshots
        {where_sql}
        """,
        params,
    ).fetchone()

    hourly_rows = conn.execute(
        f"""
        SELECT
            hour_of_day,
            COUNT(*) AS samples,
            ROUND(AVG(doc14_pct), 1) AS doc14_pct,
            ROUND(AVG(avg_delay_sec) / 60.0, 2) AS avg_delay_mins,
            ROUND(AVG(traffic_congestion_pct), 1) AS congestion_pct,
            ROUND(AVG(total_buses), 1) AS avg_buses
        FROM telemetry_snapshots
        {where_sql}
        GROUP BY hour_of_day
        ORDER BY hour_of_day ASC
        """,
        params,
    ).fetchall()

    seasonal_rows = conn.execute(
        """
        SELECT
            season,
            COUNT(*) AS samples,
            ROUND(AVG(doc14_pct), 1) AS doc14_pct,
            ROUND(AVG(avg_delay_sec) / 60.0, 2) AS avg_delay_mins,
            ROUND(AVG(traffic_congestion_pct), 1) AS congestion_pct,
            ROUND(AVG(total_buses), 1) AS avg_buses
        FROM telemetry_snapshots
        GROUP BY season
        """
    ).fetchall()
    conn.close()

    return {
        "summary": dict(summary) if summary else {},
        "hourly": [dict(r) for r in hourly_rows],
        "seasonal": [dict(r) for r in seasonal_rows],
    }

def get_bus_key_py(bus):
    v = bus.get("vehicle") or {}
    svc = bus.get("service") or {}
    return str(v.get("id") or v.get("reg") or v.get("name") or f"{svc.get('line_name', '?')}-{bus.get('destination', '')}")


def _extract_bus_duty_fields(bus):
    v = bus.get("vehicle") or {}
    svc = bus.get("service") or {}
    j = bus.get("journey") or {}

    veh_id = str(v.get("id") or "").strip()
    fleet_name = str(v.get("name") or "").strip()
    reg = str(v.get("reg") or "").strip()
    line_name = str(svc.get("line_name") or "?").strip()
    destination = str(bus.get("destination") or "Not in service").strip()

    op_name = ""
    for cand in (bus.get("operator"), svc.get("operator"), v.get("operator"), bus.get("operator_name"), bus.get("noc"), svc.get("noc")):
        if isinstance(cand, dict):
            op_name = str(cand.get("name") or cand.get("operator_name") or cand.get("short_name") or cand.get("code") or "").strip()
        elif cand:
            op_name = str(cand).strip()
        if op_name:
            break

    block_ref = ""
    for k in ("block", "block_ref", "block_number", "duty", "duty_number", "working", "vehicle_block"):
        val = bus.get(k) or j.get(k)
        if val is not None and str(val).strip():
            block_ref = str(val).strip()
            break

    journey_ref = ""
    for k in ("journey_ref", "vehicle_journey_ref", "trip_id", "journey_id", "ticket_machine_code", "id", "ref", "code"):
        val = bus.get(k) if k != "id" else j.get(k)
        if val is None:
            val = j.get(k)
        if val is not None and str(val).strip():
            journey_ref = str(val).strip()
            break

    aimed_dep = ""
    for k in ("departure_time", "origin_aimed_departure_time", "aimed_departure_time", "start_time"):
        val = bus.get(k) or j.get(k)
        if val is not None and str(val).strip():
            aimed_dep = str(val).strip()
            break

    return {
        "vehicle_key": get_bus_key_py(bus),
        "vehicle_id": veh_id,
        "fleet_name": fleet_name,
        "reg": reg,
        "operator_name": op_name,
        "line_name": line_name,
        "destination": destination,
        "block_ref": block_ref,
        "journey_ref": journey_ref,
        "aimed_dep": aimed_dep,
    }


def record_vehicle_duties(buses):
    """Logs every trip / duty leg operated by each vehicle per calendar day into SQLite."""
    init_analytics_db()
    if not isinstance(buses, list) or not buses:
        return
    now = datetime.now()
    service_date = now.strftime("%Y-%m-%d")
    now_hm = now.strftime("%H:%M:%S")
    now_ts = time.time()

    with ANALYTICS_DB_LOCK:
        conn = get_analytics_conn()
        for bus in buses:
            coords = bus.get("coordinates")
            if not coords or len(coords) < 2:
                continue
            lon, lat = float(coords[0]), float(coords[1])
            meta = _extract_bus_duty_fields(bus)
            delay = bus.get("delay")
            delay_val = float(delay) if delay is not None else None

            last = conn.execute(
                """
                SELECT * FROM vehicle_trip_history
                WHERE service_date = ? AND vehicle_key = ?
                ORDER BY id DESC LIMIT 1
                """,
                (service_date, meta["vehicle_key"]),
            ).fetchone()

            same_trip = False
            if last:
                same_line = (last["line_name"] or "") == meta["line_name"]
                same_dest = (last["destination"] or "") == meta["destination"]
                same_jref = (
                    (not meta["journey_ref"] and not last["journey_ref"])
                    or (meta["journey_ref"] == (last["journey_ref"] or ""))
                )
                same_dep = (
                    (not meta["aimed_dep"] and not last["aimed_dep"])
                    or (meta["aimed_dep"] == (last["aimed_dep"] or ""))
                )
                gap_ok = (now_ts - float(last["last_ts"])) <= 2700
                same_trip = same_line and same_dest and same_jref and same_dep and gap_ok

            if same_trip:
                prev_max = last["max_delay_sec"]
                if delay_val is None:
                    new_max = prev_max
                elif prev_max is None:
                    new_max = delay_val
                else:
                    new_max = max(float(prev_max), delay_val)

                conn.execute(
                    """
                    UPDATE vehicle_trip_history
                    SET last_seen = ?,
                        last_ts = ?,
                        last_lat = ?,
                        last_lon = ?,
                        max_delay_sec = ?,
                        last_delay_sec = COALESCE(?, last_delay_sec),
                        block_ref = COALESCE(NULLIF(?, ''), block_ref),
                        journey_ref = COALESCE(NULLIF(?, ''), journey_ref),
                        aimed_dep = COALESCE(NULLIF(?, ''), aimed_dep),
                        pings = pings + 1
                    WHERE id = ?
                    """,
                    (
                        now_hm,
                        now_ts,
                        lat,
                        lon,
                        new_max,
                        delay_val,
                        meta["block_ref"],
                        meta["journey_ref"],
                        meta["aimed_dep"],
                        last["id"],
                    ),
                )
            else:
                conn.execute(
                    """
                    INSERT INTO vehicle_trip_history (
                        service_date, vehicle_key, vehicle_id, fleet_name, reg,
                        operator_name, line_name, destination, block_ref,
                        journey_ref, aimed_dep, first_seen, last_seen,
                        first_ts, last_ts, last_lat, last_lon,
                        max_delay_sec, last_delay_sec, pings
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                    """,
                    (
                        service_date,
                        meta["vehicle_key"],
                        meta["vehicle_id"],
                        meta["fleet_name"],
                        meta["reg"],
                        meta["operator_name"],
                        meta["line_name"],
                        meta["destination"],
                        meta["block_ref"],
                        meta["journey_ref"],
                        meta["aimed_dep"],
                        now_hm,
                        now_hm,
                        now_ts,
                        now_ts,
                        lat,
                        lon,
                        delay_val,
                        delay_val,
                    ),
                )
        conn.commit()
        conn.close()


def _fetch_bustimes_vehicle_journeys(veh_id: str, service_date: str):
    """Fetches historical journeys for a vehicle/date from bustimes.org if available."""
    if not veh_id or not veh_id.isdigit():
        return []
    results = []
    # Try bustimes.org JSON endpoint first, then parse HTML vehicle history table if needed
    urls = [
        f"https://bustimes.org/vehicles/{veh_id}/journeys.json?date={urllib.parse.quote(service_date)}",
        f"https://bustimes.org/api/vehiclejourneys/?vehicle={urllib.parse.quote(veh_id)}&date={urllib.parse.quote(service_date)}",
    ]
    for url in urls:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
            raw = urllib.request.urlopen(req, timeout=8).read().decode("utf-8", errors="replace")
            parsed = json.loads(raw)
            items = parsed.get("results") if isinstance(parsed, dict) else parsed
            if isinstance(items, list) and items:
                for it in items:
                    svc = it.get("service") or {}
                    line = str(it.get("line_name") or svc.get("line_name") or it.get("route_name") or "?").strip()
                    dest = str(it.get("destination") or it.get("headsign") or "").strip()
                    dep = str(it.get("datetime") or it.get("start_time") or it.get("departure_time") or "").strip()
                    if "T" in dep:
                        dep = dep.split("T", 1)[1][:5]
                    code = str(it.get("code") or it.get("id") or "").strip()
                    results.append({
                        "source": "bustimes.org",
                        "line_name": line,
                        "destination": dest or "Scheduled Journey",
                        "block_ref": str(it.get("block") or "").strip(),
                        "journey_ref": code,
                        "aimed_dep": dep,
                        "first_seen": dep or "--:--",
                        "last_seen": "",
                        "max_delay_sec": None,
                        "last_delay_sec": None,
                        "pings": None,
                    })
                return results
        except Exception:
            pass
    return results


def get_vehicle_history_payload(vehicle_key: str, veh_id: str, fleet_name: str, reg: str, service_date: str):
    init_analytics_db()
    if not service_date:
        service_date = datetime.now().strftime("%Y-%m-%d")

    conn = get_analytics_conn()
    clauses = ["vehicle_key = ?"]
    params = [service_date, vehicle_key]
    if veh_id:
        clauses.append("vehicle_id = ?")
        params.append(veh_id)
    if reg:
        clauses.append("reg = ?")
        params.append(reg)
    if fleet_name:
        clauses.append("fleet_name = ?")
        params.append(fleet_name)

    where_veh = " OR ".join(clauses)
    rows = conn.execute(
        f"""
        SELECT * FROM vehicle_trip_history
        WHERE service_date = ? AND ({where_veh})
        ORDER BY first_ts ASC
        """,
        params,
    ).fetchall()

    date_rows = conn.execute(
        f"""
        SELECT DISTINCT service_date FROM vehicle_trip_history
        WHERE ({where_veh})
        ORDER BY service_date DESC
        LIMIT 60
        """,
        params[1:],
    ).fetchall()
    conn.close()

    local_trips = []
    for r in rows:
        local_trips.append({
            "source": "Local Tracker",
            "line_name": r["line_name"] or "?",
            "destination": r["destination"] or "Not in service",
            "block_ref": r["block_ref"] or "",
            "journey_ref": r["journey_ref"] or "",
            "aimed_dep": r["aimed_dep"] or "",
            "first_seen": r["first_seen"],
            "last_seen": r["last_seen"],
            "max_delay_sec": r["max_delay_sec"],
            "last_delay_sec": r["last_delay_sec"],
            "pings": r["pings"],
            "last_lat": r["last_lat"],
            "last_lon": r["last_lon"],
        })

    remote_trips = _fetch_bustimes_vehicle_journeys(veh_id, service_date)
    available_dates = [r["service_date"] for r in date_rows]
    today_str = datetime.now().strftime("%Y-%m-%d")
    if today_str not in available_dates:
        available_dates.insert(0, today_str)

    return {
        "service_date": service_date,
        "vehicle_key": vehicle_key,
        "vehicle_id": veh_id,
        "fleet_name": fleet_name,
        "reg": reg,
        "available_dates": available_dates,
        "local_trips": local_trips,
        "remote_trips": remote_trips,
        "bustimes_url": f"https://bustimes.org/vehicles/{veh_id}?date={urllib.parse.quote(service_date)}" if veh_id and veh_id.isdigit() else "",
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
    try:
        record_vehicle_duties(buses)
    except Exception:
        pass
    try:
        record_telemetry_snapshot(buses)
    except Exception:
        pass
    try:
        record_replay_frame(buses)
    except Exception:
        pass

def background_vehicle_tracker():
    # Continuously track East Sussex / Brighton / Lewes / Hastings / Tunbridge Wells corridor every 15s
    corridor_url = "https://bustimes.org/vehicles.json?ymax=51.15&ymin=50.72&xmax=0.85&xmin=-0.30"
    while True:
        try:
            req = urllib.request.Request(corridor_url, headers={"User-Agent": "Mozilla/5.0"})
            raw = urllib.request.urlopen(req, timeout=15).read()
            buses = json.loads(raw.decode("utf-8"))
            record_vehicles_batch(buses)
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

HTML = """<!DOCTYPE html>
<html>
<head>
  <title>East Sussex Live Bus & Traffic Control</title>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
  <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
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
      border: 2px solid #111; border-radius: 50%; width: 22px; height: 22px;
      line-height: 20px; text-align: center; box-shadow: 0 2px 5px rgba(0,0,0,0.4);
    }
    .legend {
      background: rgba(255,255,255,0.95); padding: 10px 12px; border-radius: 8px;
      box-shadow: 0 2px 10px rgba(0,0,0,0.2); font-size: 12px; line-height: 1.6;
    }
    .dot { display: inline-block; width: 11px; height: 11px; border-radius: 3px; margin-right: 6px; vertical-align: middle; }
    #fleet-board {
      display: none; position: fixed; top: 56px; left: 0; bottom: 0; width: 360px; max-width: 92vw;
      z-index: 1150; background: #0f172a; color: #f8fafc; border-right: 1px solid #334155;
      box-shadow: 6px 0 24px rgba(0,0,0,0.45); flex-direction: column;
    }
    #fleet-board-header {
      padding: 12px 14px; border-bottom: 1px solid #1e293b; display: flex;
      justify-content: space-between; align-items: center; font-weight: 800; font-size: 13px; color: #38bdf8;
    }
    #fleet-board-list { flex: 1; overflow-y: auto; padding: 8px; }
    .fleet-row {
      background: #1e293b; border: 1px solid #334155; border-radius: 7px;
      padding: 8px 10px; margin-bottom: 7px; cursor: pointer; font-size: 12px;
      transition: border-color 0.15s ease;
    }
    .fleet-row:hover { border-color: #38bdf8; }
    .fleet-row-top { display: flex; justify-content: space-between; align-items: center; margin-bottom: 3px; }
    .fleet-pill { padding: 1px 6px; border-radius: 4px; font-weight: 800; font-size: 11px; color: white; }
    #analytics-drawer {
      display: none; position: fixed; top: 56px; left: 0; right: 0; bottom: 0;
      z-index: 1250; background: #0b1120; color: #f8fafc; overflow-y: auto;
      padding: 18px 22px 34px 22px;
    }
    .an-header {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
      gap: 12px; border-bottom: 1px solid #1e293b; padding-bottom: 12px; margin-bottom: 16px;
    }
    .an-title { font-size: 16px; font-weight: 800; color: #38bdf8; }
    .an-controls { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
    .an-select {
      background: #1e293b; color: #f8fafc; border: 1px solid #334155;
      padding: 6px 10px; border-radius: 6px; font-size: 12px; font-weight: 600;
    }
    .kpi-grid {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
      gap: 12px; margin-bottom: 18px;
    }
    .kpi-card {
      background: #0f172a; border: 1px solid #1e293b; border-radius: 10px; padding: 13px 15px;
    }
    .kpi-label { font-size: 11px; color: #94a3b8; text-transform: uppercase; font-weight: 700; }
    .kpi-val { font-size: 22px; font-weight: 800; color: #f8fafc; margin-top: 4px; }
    .kpi-sub { font-size: 11px; color: #38bdf8; margin-top: 2px; }
    .chart-grid {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 16px;
    }
    .chart-card {
      background: #0f172a; border: 1px solid #1e293b; border-radius: 10px; padding: 14px 16px;
    }
    .chart-card h4 { margin: 0 0 10px 0; font-size: 13px; color: #e2e8f0; }
    .chart-wrap { position: relative; height: 270px; width: 100%; }
    #vehicle-history-drawer {
      display: none; position: fixed; top: 56px; right: 0; bottom: 0; width: 410px; max-width: 95vw;
      z-index: 1220; background: #0f172a; color: #f8fafc; border-left: 1px solid #334155;
      box-shadow: -8px 0 28px rgba(0,0,0,0.5); flex-direction: column;
    }
    .vh-header {
      padding: 13px 15px; border-bottom: 1px solid #1e293b; background: #0b1120;
    }
    .vh-title-row {
      display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px;
    }
    .vh-date-bar {
      display: flex; gap: 7px; align-items: center; flex-wrap: wrap;
    }
    .vh-date-input {
      background: #1e293b; color: #f8fafc; border: 1px solid #334155;
      padding: 5px 8px; border-radius: 6px; font-size: 12px; font-weight: 600;
    }
    #vh-body { flex: 1; overflow-y: auto; padding: 12px 14px; }
    .vh-card {
      background: #1e293b; border: 1px solid #334155; border-radius: 8px;
      padding: 9px 11px; margin-bottom: 9px; font-size: 12px;
    }
    .vh-card-top {
      display: flex; justify-content: space-between; align-items: center; gap: 6px; margin-bottom: 4px;
    }
    .vh-route-pill {
      background: #0284c7; color: #fff; font-weight: 800; font-size: 11px;
      padding: 2px 7px; border-radius: 5px;
    }
    .vh-meta { color: #94a3b8; font-size: 11px; line-height: 1.45; }
    .map-search-box {
      background: rgba(15, 23, 42, 0.95); border: 1px solid #334155; border-radius: 10px;
      padding: 6px; width: 320px; max-width: calc(100vw - 28px);
      box-shadow: 0 6px 20px rgba(0,0,0,0.35); color: #f8fafc;
    }
    .map-search-row { display: flex; gap: 5px; align-items: center; }
    .map-search-input {
      flex: 1; background: #1e293b; border: 1px solid #334155; color: #f8fafc;
      padding: 7px 10px; border-radius: 7px; font-size: 12px; outline: none;
    }
    .map-search-input:focus { border-color: #38bdf8; }
    .map-search-input::placeholder { color: #94a3b8; }
    .map-search-results {
      margin-top: 6px; max-height: 240px; overflow-y: auto; display: none;
      border-top: 1px solid #1e293b; padding-top: 4px;
    }
    .map-search-item {
      padding: 7px 8px; border-radius: 6px; cursor: pointer; font-size: 12px;
      border-bottom: 1px solid #1e293b;
    }
    .map-search-item:hover { background: #1e293b; }
    .map-search-sub { font-size: 10px; color: #94a3b8; margin-top: 1px; }
    .alert-badge-pill {
      display: inline-flex; align-items: center; gap: 5px;
      background: #1e293b; border: 1px solid #334155; color: #e2e8f0;
      padding: 5px 9px; border-radius: 6px; font-size: 11px; font-weight: 700; cursor: pointer;
    }
    .alert-badge-pill.has-alerts {
      background: rgba(220, 38, 38, 0.22); border-color: #ef4444; color: #fca5a5;
    }
    .side-drawer {
      display: none; position: fixed; top: 56px; right: 0; bottom: 0; width: 410px; max-width: 95vw;
      z-index: 1230; background: #0f172a; color: #f8fafc; border-left: 1px solid #334155;
      box-shadow: -8px 0 28px rgba(0,0,0,0.5); flex-direction: column;
    }
    .sd-header {
      padding: 13px 15px; border-bottom: 1px solid #1e293b; background: #0b1120;
      display: flex; justify-content: space-between; align-items: center;
    }
    .sd-body { flex: 1; overflow-y: auto; padding: 12px 14px; }
    .sd-card {
      background: #1e293b; border: 1px solid #334155; border-radius: 8px;
      padding: 9px 11px; margin-bottom: 8px; font-size: 12px;
    }
    #replay-bar {
      display: none; position: fixed; bottom: 18px; left: 50%; transform: translateX(-50%);
      z-index: 1200; background: rgba(15, 23, 42, 0.96); color: #f8fafc;
      border: 1px solid #38bdf8; border-radius: 12px; padding: 10px 14px;
      width: 540px; max-width: calc(100vw - 24px); box-shadow: 0 10px 30px rgba(0,0,0,0.55);
    }
    .alert-chip {
      display: inline-block; font-size: 10px; font-weight: 800; padding: 1px 6px;
      border-radius: 4px; margin-right: 4px;
    }
    .chip-bunch { background: #7c3aed; color: #fff; }
    .chip-severe { background: #dc2626; color: #fff; }
    .chip-early { background: #f59e0b; color: #111; }
  </style>
</head>
<body>

<div id="toolbar">
  <div class="brand-box" id="brandBox"></div>
  <div class="divider"></div>
  <select id="quickRouteSelect" class="an-select" style="padding:5px 8px;" onchange="applyQuickRouteFilter(this.value)" title="Quick route filter">
    <option value="">All Routes</option>
  </select>
  <input type="text" id="routeFilter" placeholder="Filter route / fleet / block..." oninput="renderFilteredBuses()" />
  <button id="delayToggle" class="btn" onclick="toggleDelayedOnly()">Delayed Only (+5m)</button>
  <button id="fleetBoardBtn" class="btn" onclick="toggleFleetBoard()">Live Fleet Board</button>
  <button id="alertsBtn" class="alert-badge-pill" onclick="toggleAlertsDrawer()" title="Live bunching, severe delay & corridor hotspot alerts">⚠️ Alerts: 0</button>
  <button id="shiftLogBtn" class="btn" onclick="toggleShiftLogDrawer()">Shift Log</button>
  <button id="replayBtn" class="btn" onclick="toggleReplayBar()">Replay</button>
  <div class="divider"></div>
  <button class="btn" onclick="jumpTo(50.7685, 0.2845, 15)">Eastbourne Centre</button>
  <button class="btn" onclick="jumpTo(50.8225, 0.2445, 14)">Polegate / A27</button>
  <button class="btn" onclick="jumpTo(50.8620, 0.2565, 14)">Hailsham</button>
  <button class="btn" onclick="jumpTo(50.8715, 0.0115, 14)">Lewes Station</button>
  <button class="btn" onclick="jumpTo(50.7950, 0.1600, 12)">All Corridor</button>
  <div class="divider"></div>
  <div id="compliance-pill" onclick="toggleComplianceModal()" title="Click for Statutory Doc 14 breakdown">
    <span class="comp-dot"></span>
    <span id="comp-text">Doc 14: --% (Target 95%)</span>
  </div>
  <button id="analyticsBtn" class="btn" style="border-color:#38bdf8; color:#38bdf8;" onclick="toggleAnalyticsDrawer()">KPIs & Seasonal Trends</button>
  <button id="refreshToggle" class="btn" onclick="toggleAutoRefresh()" title="Pause or resume 15s live feed">Auto: 15s</button>
  <div id="status-pill">Connecting...</div>
</div>

<div id="compliance-modal">
  <h3>
    <span>STC Statutory Doc 14 Compliance</span>
    <span style="cursor:pointer; color:#94a3b8;" onclick="toggleComplianceModal()">✕</span>
  </h3>
  <div id="comp-summary" style="font-weight:700; font-size:13px;">Calculating live adherence...</div>
  <div class="comp-bar-bg" id="comp-bar"></div>
  <div class="comp-row"><span>✅ Compliant (-59s to +5m59s):</span><strong id="c-ontime">0</strong></div>
  <div class="comp-row"><span>⚠️ Early (&gt; 1 min early):</span><strong id="c-early" style="color:#fbbf24;">0</strong></div>
  <div class="comp-row"><span>🟠 Late (+6m to +10m):</span><strong id="c-late" style="color:#fb923c;">0</strong></div>
  <div class="comp-row"><span>🔴 Severe (&gt; 10 min late):</span><strong id="c-severe" style="color:#f87171;">0</strong></div>
  <div class="comp-row" style="border-bottom:none;"><span>⚪ Excluded (Dead run / No timetable):</span><strong id="c-unsched" style="color:#94a3b8;">0</strong></div>
  <div class="comp-note" id="comp-regulatory-note">
    Traffic Commissioner benchmark: <strong>95.0%</strong> within tolerance window.
  </div>
</div>

<div id="fleet-board">
  <div id="fleet-board-header">
    <span id="fleet-board-title">Live Fleet Board (0)</span>
    <span style="cursor:pointer; color:#94a3b8; font-size:15px;" onclick="toggleFleetBoard()">✕</span>
  </div>
  <div id="fleet-board-list"></div>
</div>

<div id="analytics-drawer">
  <div class="an-header">
    <div>
      <div class="an-title">Scoped Bus & Traffic Flow KPIs: Stagecoach Eastbourne • B&amp;H 12 &amp; 28 • Metrobus 500</div>
      <div id="an-meta" style="font-size:11px; color:#94a3b8;">Loading historical telemetry...</div>
    </div>
    <div class="an-controls">
      <select id="anSeason" class="an-select" onchange="loadAnalyticsData()">
        <option value="ALL">All Seasons</option>
        <option value="Spring">Spring (Mar–May)</option>
        <option value="Summer">Summer (Jun–Aug)</option>
        <option value="Autumn">Autumn (Sep–Nov)</option>
        <option value="Winter">Winter (Dec–Feb)</option>
      </select>
      <select id="anDayType" class="an-select" onchange="loadAnalyticsData()">
        <option value="ALL">All Days (Mon–Sun)</option>
        <option value="Weekday">Weekdays (Mon–Fri)</option>
        <option value="Weekend">Weekends (Sat–Sun)</option>
      </select>
      <a href="/analytics/export.csv" class="btn" style="text-decoration:none;">Export CSV</a>
      <button class="btn active-delay" onclick="toggleAnalyticsDrawer()">Back to Live Map</button>
    </div>
  </div>

  <div class="kpi-grid">
    <div class="kpi-card">
      <div class="kpi-label">Avg Doc 14 Punctuality</div>
      <div class="kpi-val" id="kpi-doc14">--%</div>
      <div class="kpi-sub">Statutory Target: 95.0%</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Mean Schedule Deviation</div>
      <div class="kpi-val" id="kpi-delay">-- min</div>
      <div class="kpi-sub">+ late / - early</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Corridor Traffic Congestion</div>
      <div class="kpi-val" id="kpi-cong">--%</div>
      <div class="kpi-sub">Stagecoach EB • B&amp;H 12/28 • Metrobus 500</div>
    </div>
    <div class="kpi-card">
      <div class="kpi-label">Avg Active Fleet / Snapshot</div>
      <div class="kpi-val" id="kpi-buses">--</div>
      <div class="kpi-sub" id="kpi-samples">0 logged snapshots</div>
    </div>
  </div>

  <div class="chart-grid">
    <div class="chart-card">
      <h4>Time-of-Day Profile: Bus Delay (mins) vs Traffic Congestion (%)</h4>
      <div class="chart-wrap"><canvas id="hourlyChart"></canvas></div>
    </div>
    <div class="chart-card">
      <h4>Time-of-Day Profile: Doc 14 Punctuality (%) & Active Fleet Volume</h4>
      <div class="chart-wrap"><canvas id="punctualityChart"></canvas></div>
    </div>
    <div class="chart-card">
      <h4>Seasonal Comparison: Punctuality (%) vs Traffic Congestion (%)</h4>
      <div class="chart-wrap"><canvas id="seasonalChart"></canvas></div>
    </div>
  </div>
</div>

<div id="vehicle-history-drawer">
  <div class="vh-header">
    <div class="vh-title-row">
      <div>
        <div id="vh-title" style="font-weight:800; font-size:14px; color:#38bdf8;">Vehicle Duty &amp; Trip History</div>
        <div id="vh-sub" style="font-size:11px; color:#94a3b8;">Select a bus to view today's workings</div>
      </div>
      <span style="cursor:pointer; color:#94a3b8; font-size:16px;" onclick="closeVehicleHistory()">✕</span>
    </div>
    <div class="vh-date-bar">
      <button class="btn" onclick="stepVehicleHistoryDate(-1)" title="Previous day">◀ Prev</button>
      <input type="date" id="vhDatePicker" class="vh-date-input" onchange="loadVehicleHistoryForDate(this.value)" />
      <button class="btn" onclick="stepVehicleHistoryDate(1)" title="Next day">Next ▶</button>
      <button class="btn" onclick="setVehicleHistoryToday()">Today</button>
      <button class="btn" style="background:#16a34a; border-color:#4ade80; color:#fff;" onclick="exportVehicleHistoryCsv()" title="Download vehicle duties as CSV">CSV</button>
    </div>
    <div id="vh-quick-dates" style="margin-top:7px; display:flex; gap:5px; flex-wrap:wrap;"></div>
  </div>
  <div id="vh-body"></div>
</div>

<!-- Live Stop Departures & Catchment Drawer -->
<div id="stop-drawer" class="side-drawer">
  <div class="sd-header">
    <div>
      <div id="sd-stop-title" style="font-weight:800; font-size:14px; color:#38bdf8;">Stop Departures</div>
      <div id="sd-stop-sub" style="font-size:11px; color:#94a3b8;">Click any NaPTAN stop on the map</div>
    </div>
    <span style="cursor:pointer; color:#94a3b8; font-size:16px;" onclick="closeStopDrawer()">✕</span>
  </div>
  <div style="padding:9px 14px; border-bottom:1px solid #1e293b; display:flex; gap:6px; flex-wrap:wrap; background:#0f172a;">
    <button class="btn" style="border-color:#0284c7; color:#38bdf8;" onclick="drawStopCatchment(400)">400m Walk Ring (5m)</button>
    <button class="btn" style="border-color:#7c3aed; color:#c4b5fd;" onclick="drawStopCatchment(800)">800m Walk Ring (10m)</button>
    <button class="btn" onclick="clearCatchmentRings()">Clear Rings</button>
  </div>
  <div id="sd-stop-body" class="sd-body"></div>
</div>

<!-- Threshold, Bunching & Corridor Hotspots Drawer -->
<div id="alerts-drawer" class="side-drawer">
  <div class="sd-header">
    <div>
      <div style="font-weight:800; font-size:14px; color:#f87171;">Control Regulation &amp; Live Alerts</div>
      <div id="al-sub" style="font-size:11px; color:#94a3b8;">Suggested short-turns, run-light recovery, spacing holds &amp; hotspots</div>
    </div>
    <span style="cursor:pointer; color:#94a3b8; font-size:16px;" onclick="toggleAlertsDrawer()">✕</span>
  </div>
  <div id="alerts-body" class="sd-body"></div>
</div>

<!-- Persistent SQLite Shift Handover & Incident Log -->
<div id="shift-drawer" class="side-drawer">
  <div class="sd-header">
    <div>
      <div style="font-weight:800; font-size:14px; color:#38bdf8;">Control Room Shift &amp; Handover Log</div>
      <div style="font-size:11px; color:#94a3b8;">Saved in SQLite across shifts &amp; restarts</div>
    </div>
    <span style="cursor:pointer; color:#94a3b8; font-size:16px;" onclick="toggleShiftLogDrawer()">✕</span>
  </div>
  <div style="padding:10px 14px; border-bottom:1px solid #1e293b; background:#0b1120;">
    <div style="display:flex; gap:6px; margin-bottom:6px;">
      <select id="shiftCat" class="an-select" style="flex:1;">
        <option value="Regulation Order">Regulation Order</option>
        <option value="Diversion">Diversion / Closure</option>
        <option value="Delay">Corridor Delay</option>
        <option value="Rail Replacement">Rail Replacement</option>
        <option value="Fleet / Driver">Fleet / Duty Note</option>
        <option value="General">General Handover</option>
      </select>
      <input id="shiftRef" class="vh-date-input" style="width:130px;" placeholder="Route / Stop..." />
    </div>
    <div style="display:flex; gap:6px;">
      <input id="shiftText" class="vh-date-input" style="flex:1;" placeholder="Enter operational handover note..." onkeydown="if(event.key==='Enter') submitShiftNote()" />
      <button class="btn" style="background:#0284c7; border-color:#38bdf8; color:#fff;" onclick="submitShiftNote()">Log</button>
    </div>
  </div>
  <div id="shift-body" class="sd-body"></div>
</div>

<!-- Snapshot Replay Scrubber Bar -->
<div id="replay-bar">
  <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:6px;">
    <strong style="font-size:12px; color:#38bdf8;">⏪ Today's Snapshot Replay Scrubber</strong>
    <div style="display:flex; gap:6px; align-items:center;">
      <span id="replayTimeLabel" style="font-size:12px; font-weight:800; color:#fbbf24;">Live Mode</span>
      <button class="btn" style="padding:2px 7px; font-size:11px;" onclick="exitReplayMode()">Return to Live</button>
    </div>
  </div>
  <input type="range" id="replaySlider" min="0" max="0" value="0" style="width:100%; accent-color:#38bdf8; cursor:pointer;" oninput="scrubReplayFrame(this.value)" />
  <div id="replayMeta" style="font-size:10px; color:#94a3b8; margin-top:3px;">Loading recorded snapshots...</div>
</div>

<div id="map"></div>

<script>
  const CUSTOM_LOGO = "__CUSTOM_LOGO__";

  (function initBrand() {
    const box = document.getElementById("brandBox");
    if (CUSTOM_LOGO) {
      box.innerHTML = `<img src="${CUSTOM_LOGO}" alt="Logo" /><div><div class="brand-title">EAST SUSSEX</div><div class="brand-sub">Bus & Traffic Control</div></div>`;
    } else {
      box.innerHTML = `
        <svg width="34" height="34" viewBox="0 0 36 36" fill="none" xmlns="http://www.w3.org/2000/svg">
          <rect width="36" height="36" rx="8" fill="#0284c7"/>
          <circle cx="18" cy="18" r="11" stroke="#ffffff" stroke-width="3.2"/>
          <rect x="4" y="15.5" width="28" height="5" rx="1.5" fill="#facc15"/>
        </svg>
        <div>
          <div class="brand-title">EAST SUSSEX</div>
          <div class="brand-sub">Control Room</div>
        </div>
      `;
    }
  })();

  const osmStandard = L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", { maxZoom: 19, attribution: "&copy; OpenStreetMap contributors" });
  const transitBase = L.tileLayer("https://tileserver.memomaps.de/tilegen/{z}/{x}/{y}.png", { maxZoom: 18, attribution: "&copy; OpenStreetMap &copy; ÖPNVKarte" });
  const cyclOsmBase = L.tileLayer("https://{s}.tile-cyclosm.openstreetmap.fr/cyclosm/{z}/{x}/{y}.png", { subdomains: "abc", maxZoom: 20, attribution: "&copy; OpenStreetMap &copy; CyclOSM" });
  const satelliteMap = L.tileLayer("https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}", { maxZoom: 19, attribution: "&copy; Esri" });
  const railOverlay = L.tileLayer("https://tiles.openrailwaymap.org/standard/{z}/{x}/{y}.png", { maxZoom: 19, opacity: 0.85, attribution: "&copy; OpenRailwayMap" });
  const railSignalsOverlay = L.tileLayer("https://tiles.openrailwaymap.org/signals/{z}/{x}/{y}.png", { maxZoom: 19, opacity: 0.85, attribution: "&copy; OpenRailwayMap" });
  const trafficFlow = L.tileLayer("/traffic-tile/{z}/{x}/{y}.png", { opacity: 0.8, maxZoom: 19 });

  const busLayer = L.layerGroup();
  const catchmentLayer = L.layerGroup();
  const regulationLayer = L.layerGroup();
  const trailLayer = L.layerGroup();
  const stopLayer = L.layerGroup();
  const roadworksLayer = L.layerGroup();

  const map = L.map("map", { center: [50.7685, 0.2845], zoom: 15, layers: [osmStandard, catchmentLayer, regulationLayer, trailLayer, stopLayer, busLayer, roadworksLayer] });

  L.control.layers(
    {
      "UK Street Map (OSM)": osmStandard,
      "Public Transit Map (Bus & Rail)": transitBase,
      "Cycle & Speed-Limit Map (CyclOSM)": cyclOsmBase,
      "Satellite Aerial": satelliteMap
    },
    {
      "Live Buses": busLayer,
      "Official DfT NaPTAN Stops": stopLayer,
      "Roadworks & Closures": roadworksLayer,
      "Railway Lines (OpenRailwayMap)": railOverlay,
      "Railway Signals & Protection": railSignalsOverlay,
      "Live Traffic Flow": trafficFlow
    },
    { collapsed: true }
  ).addTo(map);

  const legend = L.control({ position: "bottomleft" });
  legend.onAdd = function () {
    const div = L.DomUtil.create("div", "legend");
    div.innerHTML = `
      <strong>Control Legend</strong><br>
      <span class="dot" style="background:#f59e0b"></span>Early (&gt;59s early)<br>
      <span class="dot" style="background:#16a34a"></span>Compliant (-59s to +5m59s)<br>
      <span class="dot" style="background:#ea580c"></span>Delayed (+6m to +10m)<br>
      <span class="dot" style="background:#dc2626"></span>Severe (&gt;10 min late)<br>
      <span class="dot" style="background:#475569"></span>Dead Run / Unscheduled<br>
      <span class="dot" style="background:#0284c7; border-radius:50%"></span>NaPTAN Bus Stop<br>
      <span class="dot" style="background:#7c3aed; border-radius:50%"></span>NaPTAN Timing Point (PTP)<br>
      <span class="dot" style="background:#e11d48; border-radius:50%"></span>Railway Station Node (910)<br>
      <span class="dot" style="background:#facc15; border:1px solid #111"></span>Roadworks / Closure
    `;
    return div;
  };
  legend.addTo(map);

  const searchPinLayer = L.layerGroup().addTo(map);
  const mapSearchControl = L.control({ position: "topleft" });
  mapSearchControl.onAdd = function () {
    const wrap = L.DomUtil.create("div", "map-search-box");
    L.DomEvent.disableClickPropagation(wrap);
    L.DomEvent.disableScrollPropagation(wrap);
    wrap.innerHTML = `
      <div class="map-search-row">
        <input id="mapPlaceInput" class="map-search-input" type="text" placeholder="Search place, postcode, street or stop..." onkeydown="if(event.key==='Enter') runMapPlaceSearch()" />
        <button class="btn" style="background:#0284c7; border-color:#38bdf8; color:#fff;" onclick="runMapPlaceSearch()">Go</button>
        <button class="btn" onclick="clearMapPlaceSearch()" title="Clear search pin">✕</button>
      </div>
      <div id="mapSearchResults" class="map-search-results"></div>
    `;
    return wrap;
  };
  mapSearchControl.addTo(map);

  async function runMapPlaceSearch() {
    const inp = document.getElementById("mapPlaceInput");
    const box = document.getElementById("mapSearchResults");
    const q = (inp.value || "").trim();
    if (!q) {
      box.style.display = "none";
      return;
    }
    box.style.display = "block";
    box.innerHTML = `<div class="map-search-sub" style="padding:6px;">Searching places &amp; NaPTAN stops...</div>`;
    try {
      const res = await fetch(`/geocode?q=${encodeURIComponent(q)}`);
      const data = await res.json();
      const items = data.results || [];
      if (!items.length) {
        box.innerHTML = `<div class="map-search-sub" style="padding:6px;">No matching places or stops found for "${q}".</div>`;
        return;
      }
      box.innerHTML = items.map((it, i) => `
        <div class="map-search-item" onclick="selectMapSearchResult(${i})">
          <div style="font-weight:700; color:#f8fafc;">${it.kind === "stop" ? "🚏 " : "📍 "}${it.label}</div>
          <div class="map-search-sub">${it.subtitle || ""}</div>
        </div>
      `).join("");
      window.__lastMapSearchItems = items;
    } catch (e) {
      box.innerHTML = `<div class="map-search-sub" style="padding:6px;">Search failed — please try again.</div>`;
    }
  }

  function selectMapSearchResult(idx) {
    const items = window.__lastMapSearchItems || [];
    const it = items[idx];
    if (!it) return;
    searchPinLayer.clearLayers();
    map.setView([it.lat, it.lon], it.kind === "stop" ? 17 : 15);
    const pinIcon = L.divIcon({
      className: "",
      html: `<div style="background:#e11d48; color:#fff; border:2px solid #fff; border-radius:50%; width:22px; height:22px; line-height:18px; text-align:center; font-weight:800; box-shadow:0 2px 6px rgba(0,0,0,0.45);">★</div>`,
      iconSize: [22, 22]
    });
    const extra = it.atco
      ? `<br><button class="btn" style="margin-top:5px; background:#0284c7; border-color:#38bdf8; color:#fff; padding:3px 8px; font-size:11px;" onclick="openStopDrawer({atco:'${it.atco}', name:'${it.label.replace(/'/g, "\'")}', lat:${it.lat}, lon:${it.lon}, locality:''})">🚏 Live Stop Departures</button>`
      : `<br><button class="btn" style="margin-top:5px; padding:3px 8px; font-size:11px;" onclick="drawPointCatchment(${it.lat}, ${it.lon}, 400)">⭕ 400m Walk Ring</button>`;
    L.marker([it.lat, it.lon], { icon: pinIcon })
      .bindPopup(`<strong>${it.label}</strong><br><span style="color:#64748b;">${it.subtitle || ""}</span>${extra}`)
      .addTo(searchPinLayer)
      .openPopup();
    document.getElementById("mapSearchResults").style.display = "none";
  }

  function clearMapPlaceSearch() {
    document.getElementById("mapPlaceInput").value = "";
    document.getElementById("mapSearchResults").style.display = "none";
    searchPinLayer.clearLayers();
  }

  let cachedBuses = [];
  let selectedBusKey = null;
  let selectedBusTrail = [];
  let delayedOnly = false;
  let autoRefreshEnabled = true;
  let refreshCountdown = 15;

  function jumpTo(lat, lon, zoom) { map.setView([lat, lon], zoom); }

  function pickFirst(obj, keys) {
    if (!obj || typeof obj !== "object") return null;
    for (const k of keys) {
      const val = obj[k];
      if (val !== null && val !== undefined && String(val).trim() !== "") return val;
    }
    return null;
  }

  function resolveOperatorName(val) {
    if (!val) return null;
    if (typeof val === "string" || typeof val === "number") {
      const s = String(val).trim();
      return s || null;
    }
    if (typeof val === "object") {
      return pickFirst(val, ["name", "operator_name", "short_name", "code", "noc", "id"]);
    }
    return null;
  }

  function extractTimetableMeta(bus) {
    const operator =
      resolveOperatorName(bus.operator) ||
      resolveOperatorName(bus.service?.operator) ||
      resolveOperatorName(bus.vehicle?.operator) ||
      resolveOperatorName(bus.operator_name) ||
      resolveOperatorName(bus.noc) ||
      resolveOperatorName(bus.service?.noc);
    const blockRef = pickFirst(bus, ["block", "block_ref", "block_number", "duty", "duty_number", "working", "vehicle_block"]) || pickFirst(bus.journey, ["block", "block_ref", "block_number", "duty", "duty_number"]);
    const journeyRef = pickFirst(bus, ["journey_ref", "vehicle_journey_ref", "trip_id", "journey_id", "ticket_machine_code"]) || pickFirst(bus.journey, ["id", "ref", "code", "vehicle_journey_ref", "start_time"]);
    const origin = pickFirst(bus, ["origin", "origin_name"]) || pickFirst(bus.journey, ["origin", "origin_name"]);
    const departureTime = pickFirst(bus, ["departure_time", "origin_aimed_departure_time", "aimed_departure_time"]) || pickFirst(bus.journey, ["departure_time", "start_time"]);
    const updatedAt = pickFirst(bus, ["last_seen", "recorded_at", "timestamp", "time"]);
    return { operator, blockRef, journeyRef, origin, departureTime, updatedAt };
  }
  function toggleDelayedOnly() {
    delayedOnly = !delayedOnly;
    document.getElementById("delayToggle").classList.toggle("active-delay", delayedOnly);
    renderFilteredBuses();
  }
  function toggleComplianceModal() {
    const modal = document.getElementById("compliance-modal");
    modal.style.display = (modal.style.display === "block") ? "none" : "block";
  }
  function getBusKey(bus) {
    const v = bus.vehicle || {};
    return String(v.id || v.reg || v.name || `${bus.service?.line_name || "?"}-${bus.destination || ""}`);
  }

  async function selectBusForTrail(key) {
    selectedBusKey = key;
    try {
      const res = await fetch(`/trail?key=${encodeURIComponent(key)}`);
      selectedBusTrail = await res.json();
    } catch (e) {
      selectedBusTrail = [];
    }
    drawSelectedTrail();
  }

  function clearSelectedTrail() {
    selectedBusKey = null;
    selectedBusTrail = [];
    trailLayer.clearLayers();
  }

  function drawSelectedTrail() {
    trailLayer.clearLayers();
    if (!selectedBusKey || !selectedBusTrail || selectedBusTrail.length === 0) return;

    const activeBus = cachedBuses.find(b => getBusKey(b) === selectedBusKey);
    const pts = [...selectedBusTrail];
    if (activeBus && activeBus.coordinates) {
      const [lon, lat] = activeBus.coordinates;
      const last = pts[pts.length - 1];
      if (!last || Math.abs(last.lat - lat) > 0.00001 || Math.abs(last.lon - lon) > 0.00001) {
        pts.push({ lat, lon, time: "Live now", delay: activeBus.delay });
      }
    }

    if (pts.length >= 2) {
      const latlngs = pts.map(p => [p.lat, p.lon]);
      L.polyline(latlngs, {
        color: "#0284c7",
        weight: 5,
        opacity: 0.92
      }).addTo(trailLayer);
    }

    pts.slice(0, -1).forEach((pt, idx) => {
      const d = pt.delay;
      const dotColor = (d === null || d === undefined) ? "#64748b"
        : (d < -59 ? "#f59e0b" : (d <= 359 ? "#16a34a" : (d <= 600 ? "#ea580c" : "#dc2626")));
      L.circleMarker([pt.lat, pt.lon], {
        radius: idx === 0 ? 5.5 : 3.5,
        color: "#ffffff",
        weight: 1.5,
        fillColor: idx === 0 ? "#0f172a" : dotColor,
        fillOpacity: 0.95
      })
      .bindTooltip(`${idx === 0 ? "Start tracked: " : "Recorded at "}${pt.time}`, { direction: "top" })
      .addTo(trailLayer);
    });
  }

  function toggleFleetBoard() {
    const board = document.getElementById("fleet-board");
    const btn = document.getElementById("fleetBoardBtn");
    const open = board.style.display !== "flex";
    board.style.display = open ? "flex" : "none";
    btn.classList.toggle("active-delay", open);
    if (open) renderFilteredBuses();
  }
  function toggleAutoRefresh() {
    autoRefreshEnabled = !autoRefreshEnabled;
    const btn = document.getElementById("refreshToggle");
    if (autoRefreshEnabled) {
      refreshCountdown = 15;
      btn.textContent = "Auto: 15s";
      btn.classList.remove("active-delay");
      updateBuses();
    } else {
      btn.textContent = "Paused";
      btn.classList.add("active-delay");
    }
  }


  function updateComplianceStats(stats) {
    const pill = document.getElementById("compliance-pill");
    const text = document.getElementById("comp-text");
    const measured = stats.ontime + stats.early + stats.late + stats.severe;

    document.getElementById("c-ontime").textContent = stats.ontime;
    document.getElementById("c-early").textContent = stats.early;
    document.getElementById("c-late").textContent = stats.late;
    document.getElementById("c-severe").textContent = stats.severe;
    document.getElementById("c-unsched").textContent = stats.unsched;
    pill.classList.remove("comp-pass", "comp-warn", "comp-fail");

    if (measured === 0) {
      text.textContent = "Doc 14: N/A (0 tracked)";
      document.getElementById("comp-summary").textContent = "No scheduled journeys currently in view.";
      document.getElementById("comp-bar").innerHTML = "";
      return;
    }

    const pct = ((stats.ontime / measured) * 100).toFixed(1);
    const numPct = parseFloat(pct);
    text.textContent = `Doc 14: ${pct}% (Target 95%)`;

    let bandText = "✅ Meeting 95% Statutory Benchmark";
    if (numPct >= 95.0) pill.classList.add("comp-pass");
    else if (numPct >= 80.0) {
      pill.classList.add("comp-warn");
      const tier = numPct >= 90 ? "Up to £100/veh" : (numPct >= 85 ? "£100–£250/veh" : "£250–£400/veh");
      bandText = `⚠️ Below 95% Target (s.155 Band: ${tier})`;
    } else {
      pill.classList.add("comp-fail");
      bandText = "🚨 Below 80% Baseline (Max s.155 Band: £400–£550/veh)";
    }

    document.getElementById("comp-summary").textContent = `${pct}% Compliant (${stats.ontime} of ${measured} tracked buses)`;
    document.getElementById("comp-regulatory-note").innerHTML = `${bandText}<br><span style="color:#64748b;">Window: -59s early to +5m59s late (Statutory Doc 14)</span>`;

    document.getElementById("comp-bar").innerHTML = `
      <div style="width:${(stats.ontime / measured) * 100}%; background:#16a34a;"></div>
      <div style="width:${(stats.early / measured) * 100}%; background:#f59e0b;"></div>
      <div style="width:${(stats.late / measured) * 100}%; background:#ea580c;"></div>
      <div style="width:${(stats.severe / measured) * 100}%; background:#dc2626;"></div>
    `;
  }

  function renderFilteredBuses() {
    const query = document.getElementById("routeFilter").value.trim().toLowerCase();
    const pill = document.getElementById("status-pill");
    const boardList = document.getElementById("fleet-board-list");
    busLayer.clearLayers();

    let shown = 0;
    const stats = { ontime: 0, early: 0, late: 0, severe: 0, unsched: 0 };
    const boardRows = [];

    cachedBuses.forEach(bus => {
      if (!bus.coordinates) return;
      const [lon, lat] = bus.coordinates;
      const line = String(bus.service?.line_name || "?");
      const dest = bus.destination || "Not in service";
      const fleet = String(bus.vehicle?.name || "Unknown");
      const reg = String(bus.vehicle?.reg || "");
      const heading = bus.heading;
      const delaySecs = bus.delay;
      const meta = extractTimetableMeta(bus);

      if (query) {
        const matchesLine = line.toLowerCase() === query || line.toLowerCase().includes(query);
        const matchesFleet = fleet.toLowerCase().includes(query) || reg.toLowerCase().includes(query);
        const matchesMeta = [meta.blockRef, meta.journeyRef, meta.operator, dest]
          .some(v => v && String(v).toLowerCase().includes(query));
        if (!matchesLine && !matchesFleet && !matchesMeta) return;
      }

      let cls = "status-unknown", txt = "Not in service / No timetable", label = line;
      if (delaySecs === null || delaySecs === undefined) {
        stats.unsched++;
      } else {
        const dMins = Math.round((delaySecs / 60) * 10) / 10;
        if (delaySecs < -59) {
          cls = "status-early"; txt = `${Math.abs(dMins)} min early (Non-compliant)`; stats.early++;
        } else if (delaySecs <= 359) {
          cls = "status-ontime"; txt = delaySecs === 0 ? "On time (Compliant)" : `${Math.abs(dMins)} min ${delaySecs < 0 ? "early" : "late"} (Compliant)`; stats.ontime++;
        } else if (delaySecs <= 600) {
          cls = "status-late"; txt = `${dMins} min late (Non-compliant)`; stats.late++;
        } else {
          cls = "status-severe"; txt = `${dMins} min late (Severe)`; stats.severe++;
        }
        if (Math.abs(dMins) >= 1) label = `${line} (${dMins > 0 ? "+" : ""}${Math.round(dMins)}m)`;
      }

      if (delayedOnly && (delaySecs === null || delaySecs === undefined || delaySecs <= 359)) return;

      const arrowHtml = (heading !== null && heading !== undefined)
        ? `<div class="heading-ring" style="transform: rotate(${heading}deg);"><div class="heading-arrow"></div></div>`
        : "";

      const icon = L.divIcon({
        className: "",
        html: `<div class="bus-wrapper">${arrowHtml}<div class="bus-badge ${cls}">${label}</div></div>`,
        iconSize: [56, 24]
      });

      const details = [
        `<strong>Route ${line}</strong> → ${dest}`,
        `<strong>Status:</strong> ${txt}`,
        `<strong>Fleet / Reg:</strong> ${fleet}${reg && !fleet.includes(reg) ? " (" + reg + ")" : ""}`,
        meta.operator ? `<strong>Operator:</strong> ${meta.operator}` : null,
        meta.blockRef ? `<strong>Block / Duty Ref:</strong> ${meta.blockRef}` : `<strong>Block / Duty Ref:</strong> <em>Not in feed</em>`,
        meta.journeyRef ? `<strong>Journey / Trip Ref:</strong> ${meta.journeyRef}` : null,
        meta.origin ? `<strong>Origin:</strong> ${meta.origin}` : null,
        meta.departureTime ? `<strong>Aimed Dep:</strong> ${meta.departureTime}` : null,
        (heading !== null && heading !== undefined) ? `<strong>Heading:</strong> ${Math.round(heading)}°` : null,
        meta.updatedAt ? `<strong>Last Ping:</strong> ${meta.updatedAt}` : null,
        `<div style="margin-top:6px; display:flex; gap:6px; flex-wrap:wrap;">
          <button class="btn" style="background:#0284c7; border-color:#38bdf8; color:#fff; padding:4px 8px; font-size:11px;" onclick="openVehicleHistoryByKey('${getBusKey(bus).replace(/'/g, "\\'")}')">📋 Today's Trips &amp; Past History</button>
        </div>`,
        `<a href="https://www.google.com/maps/@?api=1&map_action=pano&viewpoint=${lat},${lon}" target="_blank" style="color:#0284c7; font-weight:700;">Open Street View at Bus ↗</a>`
      ].filter(Boolean).join("<br>");

      const busKey = getBusKey(bus);
      const marker = L.marker([lat, lon], { icon })
        .bindPopup(details)
        .on("click", () => {
          selectBusForTrail(busKey);
          openVehicleHistory(bus);
        })
        .on("popupclose", () => {
          if (selectedBusKey === busKey) clearSelectedTrail();
        })
        .addTo(busLayer);

      if (selectedBusKey === busKey) {
        marker.openPopup();
      }

      boardRows.push({
        delaySort: (delaySecs === null || delaySecs === undefined) ? -99999 : delaySecs,
        html: `<div class="fleet-row" onclick="map.setView([${lat}, ${lon}], 16)">
          <div class="fleet-row-top">
            <span><span class="fleet-pill ${cls}">${label}</span> <strong>${dest}</strong></span>
            <span style="color:#94a3b8; font-size:11px;">${fleet}</span>
          </div>
          <div style="color:#cbd5e1; font-size:11px;">${txt}${meta.operator ? " • " + meta.operator : ""}</div>
        </div>`
      });
      shown++;
    });

    boardRows.sort((a, b) => b.delaySort - a.delaySort);
    document.getElementById("fleet-board-title").textContent = `Live Fleet Board (${shown} buses, worst delay first)`;
    boardList.innerHTML = boardRows.length
      ? boardRows.map(r => r.html).join("")
      : `<div style="color:#94a3b8; padding:12px; font-size:12px;">No buses match current filter.</div>`;

    updateComplianceStats(stats);
    syncQuickRouteDropdown(cachedBuses);
    computeLiveAlertsAndHotspots(cachedBuses);
    const modeTag = replayModeActive ? `REPLAY (${replayTimeStr})` : new Date().toLocaleTimeString();
    pill.textContent = `Showing ${shown} of ${cachedBuses.length} buses • ${modeTag}`;
  }

  async function updateBuses() {
    const b = map.getBounds();
    try {
      const res = await fetch(`/vehicles?ymax=${b.getNorth()}&ymin=${b.getSouth()}&xmax=${b.getEast()}&xmin=${b.getWest()}`);
      cachedBuses = await res.json();
      if (selectedBusKey) {
        try {
          const tr = await fetch(`/trail?key=${encodeURIComponent(selectedBusKey)}`);
          selectedBusTrail = await tr.json();
        } catch (e) {}
      }
      renderFilteredBuses();
      if (selectedBusKey) drawSelectedTrail();
    } catch (e) {
      document.getElementById("status-pill").textContent = "Retrying feed...";
    }
  }

  async function updateStops() {
    if (map.getZoom() < 13) { stopLayer.clearLayers(); return; }
    const b = map.getBounds();
    try {
      const res = await fetch(`/naptan?s=${b.getSouth()}&w=${b.getWest()}&n=${b.getNorth()}&e=${b.getEast()}`);
      const stops = await res.json();
      stopLayer.clearLayers();
      stops.forEach(st => {
        const isTiming = st.timing === "PTP" || st.timing === "TIP";
        const isRail = st.atco.startsWith("910");
        let pinClass = "stop-pin", pinChar = "B";
        if (isRail) { pinClass += " rail-point"; pinChar = "R"; }
        else if (isTiming) { pinClass += " timing-point"; pinChar = "T"; }
        const icon = L.divIcon({ className: "", html: `<div class="${pinClass}" title="${st.name}">${pinChar}</div>`, iconSize: [16, 16] });
        L.marker([st.lat, st.lon], { icon })
          .bindPopup(`<strong>${st.name}${st.indicator ? " (" + st.indicator + ")" : ""}</strong><br>${st.street || st.locality ? `${st.street}${st.street && st.locality ? ", " : ""}${st.locality}<br>` : ""}<strong>ATCO:</strong> ${st.atco}<br><button class="btn" style="margin-top:5px; background:#0284c7; border-color:#38bdf8; color:#fff; padding:4px 8px; font-size:11px;" onclick='openStopDrawer(${JSON.stringify({atco: st.atco, name: st.name, indicator: st.indicator, street: st.street, locality: st.locality, lat: st.lat, lon: st.lon})})'>🚏 Open Live Departure Board</button>`)
          .on("click", () => openStopDrawer(st))
          .addTo(stopLayer);
      });
    } catch (e) {}
  }

  async function updateRoadworks() {
    try {
      const res = await fetch("/roadworks");
      if (!res.ok) return;
      const data = await res.json();
      roadworksLayer.clearLayers();
      (data.incidents || []).forEach(inc => {
        const coords = inc.geometry?.coordinates;
        if (!coords || !coords.length) return;
        const pt = Array.isArray(coords[0]) ? coords[0] : coords;
        const desc = inc.properties?.events?.[0]?.description || "Roadwork / Incident";
        const icon = L.divIcon({ className: "", html: `<div class="work-badge">!</div>`, iconSize: [24, 24] });
        L.marker([pt[1], pt[0]], { icon }).bindPopup(`<strong>${desc}</strong>`).addTo(roadworksLayer);
      });
    } catch (e) {}
  }

  map.on("moveend", () => { updateBuses(); updateStops(); });
  updateBuses();
  updateStops();
  updateRoadworks();
  setInterval(() => {
    if (!autoRefreshEnabled) return;
    refreshCountdown--;
    if (refreshCountdown <= 0) {
      refreshCountdown = 15;
      updateBuses();
      updateStops();
    }
    document.getElementById("refreshToggle").textContent = `Auto: ${refreshCountdown}s`;
  }, 1000);
  setInterval(updateRoadworks, 120000);

  let hourlyChartInst = null;
  let punctualityChartInst = null;
  let seasonalChartInst = null;

  let activeHistoryBus = null;

  function getTodayIsoDate() {
    const d = new Date();
    const yyyy = d.getFullYear();
    const mm = String(d.getMonth() + 1).padStart(2, "0");
    const dd = String(d.getDate()).padStart(2, "0");
    return `${yyyy}-${mm}-${dd}`;
  }

  function closeVehicleHistory() {
    document.getElementById("vehicle-history-drawer").style.display = "none";
  }

  function openVehicleHistoryByKey(key) {
    const bus = cachedBuses.find(b => getBusKey(b) === key);
    if (bus) openVehicleHistory(bus);
  }

  function openVehicleHistory(bus) {
    const v = bus.vehicle || {};
    const meta = extractTimetableMeta(bus);
    activeHistoryBus = {
      key: getBusKey(bus),
      id: String(v.id || ""),
      fleet: String(v.name || "Unknown"),
      reg: String(v.reg || ""),
      operator: meta.operator || ""
    };
    const drawer = document.getElementById("vehicle-history-drawer");
    drawer.style.display = "flex";
    const titleLabel = activeHistoryBus.reg && !activeHistoryBus.fleet.includes(activeHistoryBus.reg)
      ? `${activeHistoryBus.fleet} (${activeHistoryBus.reg})`
      : activeHistoryBus.fleet;
    document.getElementById("vh-title").textContent = `${titleLabel} — Trips & Duty Log`;
    document.getElementById("vh-sub").textContent = activeHistoryBus.operator || "Live Vehicle Workings";

    const picker = document.getElementById("vhDatePicker");
    if (!picker.value) picker.value = getTodayIsoDate();
    loadVehicleHistoryForDate(picker.value);
  }

  function setVehicleHistoryToday() {
    const today = getTodayIsoDate();
    document.getElementById("vhDatePicker").value = today;
    loadVehicleHistoryForDate(today);
  }

  function stepVehicleHistoryDate(deltaDays) {
    const picker = document.getElementById("vhDatePicker");
    const base = picker.value ? new Date(picker.value + "T12:00:00") : new Date();
    base.setDate(base.getDate() + deltaDays);
    const yyyy = base.getFullYear();
    const mm = String(base.getMonth() + 1).padStart(2, "0");
    const dd = String(base.getDate()).padStart(2, "0");
    const nextStr = `${yyyy}-${mm}-${dd}`;
    picker.value = nextStr;
    loadVehicleHistoryForDate(nextStr);
  }

  async function loadVehicleHistoryForDate(dateStr) {
    if (!activeHistoryBus) return;
    const body = document.getElementById("vh-body");
    body.innerHTML = `<div style="color:#94a3b8; font-size:12px; padding:10px;">Loading workings for ${dateStr}...</div>`;

    const params = new URLSearchParams({
      key: activeHistoryBus.key,
      id: activeHistoryBus.id,
      fleet: activeHistoryBus.fleet,
      reg: activeHistoryBus.reg,
      date: dateStr
    });

    try {
      const res = await fetch(`/vehicle-history?${params.toString()}`);
      const data = await res.json();

      const quickWrap = document.getElementById("vh-quick-dates");
      const dates = (data.available_dates || []).slice(0, 7);
      quickWrap.innerHTML = dates.map(dt => {
        const activeStyle = dt === dateStr ? "background:#0284c7; border-color:#38bdf8; color:#fff;" : "";
        return `<button class="btn" style="padding:2px 7px; font-size:10px; ${activeStyle}" onclick="document.getElementById('vhDatePicker').value='${dt}'; loadVehicleHistoryForDate('${dt}')">${dt}</button>`;
      }).join("");

      const localTrips = data.local_trips || [];
      const remoteTrips = data.remote_trips || [];
      const trips = localTrips.length > 0 ? localTrips : remoteTrips;

      let html = "";
      if (data.bustimes_url) {
        html += `<div style="margin-bottom:10px; display:flex; justify-content:space-between; align-items:center;">
          <span style="font-size:11px; color:#94a3b8;">${trips.length} trip(s) recorded on ${dateStr}</span>
          <a href="${data.bustimes_url}" target="_blank" style="color:#38bdf8; font-size:11px; font-weight:700; text-decoration:none;">Full bustimes.org Log ↗</a>
        </div>`;
      } else {
        html += `<div style="margin-bottom:10px; font-size:11px; color:#94a3b8;">${trips.length} trip(s) recorded on ${dateStr}</div>`;
      }

      if (trips.length === 0) {
        html += `<div class="vh-card"><div class="vh-meta">No trips logged in the local database for <strong>${dateStr}</strong> yet. Leave the server running to automatically archive every duty and trip leg across days.</div></div>`;
      } else {
        trips.forEach((t, idx) => {
          let delayBadge = "";
          if (t.max_delay_sec !== null && t.max_delay_sec !== undefined) {
            const mins = Math.round((t.max_delay_sec / 60) * 10) / 10;
            const col = mins > 10 ? "#dc2626" : (mins > 5.9 ? "#ea580c" : (mins < -1 ? "#f59e0b" : "#16a34a"));
            delayBadge = `<span style="background:${col}; color:#fff; font-size:10px; font-weight:700; padding:1px 6px; border-radius:4px;">Peak ${mins > 0 ? "+" : ""}${mins}m</span>`;
          }
          const timeRange = t.last_seen && t.last_seen !== t.first_seen
            ? `${t.first_seen} → ${t.last_seen}`
            : (t.aimed_dep || t.first_seen || "Recorded");

          html += `<div class="vh-card">
            <div class="vh-card-top">
              <div>
                <span class="vh-route-pill">${t.line_name}</span>
                <strong style="margin-left:5px;">${t.destination}</strong>
              </div>
              ${delayBadge}
            </div>
            <div class="vh-meta">
              <strong>Observed:</strong> ${timeRange}${t.aimed_dep ? ` • <strong>Aimed Dep:</strong> ${t.aimed_dep}` : ""}<br>
              ${t.block_ref ? `<strong>Block / Duty:</strong> ${t.block_ref} • ` : ""}
              ${t.journey_ref ? `<strong>Journey Ref:</strong> ${t.journey_ref} • ` : ""}
              <span>Source: ${t.source}${t.pings ? ` (${t.pings} pings)` : ""}</span>
            </div>
          </div>`;
        });
      }

      body.innerHTML = html;
    } catch (e) {
      body.innerHTML = `<div class="vh-card"><div class="vh-meta">Unable to load vehicle history for ${dateStr}.</div></div>`;
    }
  }

  function toggleAnalyticsDrawer() {
    const drawer = document.getElementById("analytics-drawer");
    const btn = document.getElementById("analyticsBtn");
    const open = drawer.style.display !== "block";
    drawer.style.display = open ? "block" : "none";
    if (btn) btn.classList.toggle("active-delay", open);
    if (open) loadAnalyticsData();
  }

  async function loadAnalyticsData() {
    const season = document.getElementById("anSeason").value;
    const dayType = document.getElementById("anDayType").value;
    try {
      const res = await fetch(`/analytics/data?season=${encodeURIComponent(season)}&day_type=${encodeURIComponent(dayType)}`);
      const data = await res.json();
      const s = data.summary || {};

      document.getElementById("kpi-doc14").textContent = (s.avg_doc14 !== null && s.avg_doc14 !== undefined) ? `${s.avg_doc14}%` : "N/A";
      document.getElementById("kpi-delay").textContent = (s.avg_delay_mins !== null && s.avg_delay_mins !== undefined) ? `${s.avg_delay_mins > 0 ? "+" : ""}${s.avg_delay_mins} min` : "N/A";
      document.getElementById("kpi-cong").textContent = (s.avg_congestion !== null && s.avg_congestion !== undefined) ? `${s.avg_congestion}%` : "N/A";
      document.getElementById("kpi-buses").textContent = s.avg_active_buses ?? "0";
      document.getElementById("kpi-samples").textContent = `${s.samples || 0} logged 1-min snapshots`;
      document.getElementById("an-meta").textContent = s.first_sample
        ? `Recording window: ${s.first_sample} → ${s.last_sample} (auto-sampled every 60s)`
        : "Collecting initial snapshots — leave the service running to build hourly & seasonal curves.";

      const hours = Array.from({ length: 24 }, (_, h) => h);
      const byHour = {};
      (data.hourly || []).forEach(r => { byHour[r.hour_of_day] = r; });

      const labels = hours.map(h => `${String(h).padStart(2, "0")}:00`);
      const delaySeries = hours.map(h => byHour[h]?.avg_delay_mins ?? null);
      const congSeries = hours.map(h => byHour[h]?.congestion_pct ?? null);
      const doc14Series = hours.map(h => byHour[h]?.doc14_pct ?? null);
      const fleetSeries = hours.map(h => byHour[h]?.avg_buses ?? null);

      if (hourlyChartInst) hourlyChartInst.destroy();
      hourlyChartInst = new Chart(document.getElementById("hourlyChart"), {
        type: "line",
        data: {
          labels,
          datasets: [
            { label: "Avg Bus Delay (mins)", data: delaySeries, borderColor: "#f97316", backgroundColor: "rgba(249,115,22,0.2)", tension: 0.3, yAxisID: "y" },
            { label: "Traffic Congestion (%)", data: congSeries, borderColor: "#ef4444", backgroundColor: "rgba(239,68,68,0.18)", tension: 0.3, yAxisID: "y1" }
          ]
        },
        options: {
          responsive: true, maintainAspectRatio: false,
          scales: {
            x: { ticks: { color: "#94a3b8" }, grid: { color: "#1e293b" } },
            y: { position: "left", ticks: { color: "#fb923c" }, grid: { color: "#1e293b" }, title: { display: true, text: "Delay (mins)", color: "#fb923c" } },
            y1: { position: "right", min: 0, max: 100, ticks: { color: "#f87171" }, grid: { drawOnChartArea: false }, title: { display: true, text: "Congestion %", color: "#f87171" } }
          },
          plugins: { legend: { labels: { color: "#e2e8f0" } } }
        }
      });

      if (punctualityChartInst) punctualityChartInst.destroy();
      punctualityChartInst = new Chart(document.getElementById("punctualityChart"), {
        data: {
          labels,
          datasets: [
            { type: "line", label: "Doc 14 Compliance (%)", data: doc14Series, borderColor: "#22c55e", tension: 0.3, yAxisID: "y" },
            { type: "bar", label: "Active Buses Tracked", data: fleetSeries, backgroundColor: "rgba(56,189,248,0.35)", yAxisID: "y1" }
          ]
        },
        options: {
          responsive: true, maintainAspectRatio: false,
          scales: {
            x: { ticks: { color: "#94a3b8" }, grid: { color: "#1e293b" } },
            y: { position: "left", min: 0, max: 100, ticks: { color: "#4ade80" }, grid: { color: "#1e293b" } },
            y1: { position: "right", ticks: { color: "#38bdf8" }, grid: { drawOnChartArea: false } }
          },
          plugins: { legend: { labels: { color: "#e2e8f0" } } }
        }
      });

      const seasonOrder = ["Spring", "Summer", "Autumn", "Winter"];
      const bySeason = {};
      (data.seasonal || []).forEach(r => { bySeason[r.season] = r; });

      if (seasonalChartInst) seasonalChartInst.destroy();
      seasonalChartInst = new Chart(document.getElementById("seasonalChart"), {
        type: "bar",
        data: {
          labels: seasonOrder,
          datasets: [
            { label: "Doc 14 Punctuality (%)", data: seasonOrder.map(sn => bySeason[sn]?.doc14_pct ?? 0), backgroundColor: "#22c55e" },
            { label: "Traffic Congestion (%)", data: seasonOrder.map(sn => bySeason[sn]?.congestion_pct ?? 0), backgroundColor: "#ef4444" }
          ]
        },
        options: {
          responsive: true, maintainAspectRatio: false,
          scales: {
            x: { ticks: { color: "#94a3b8" }, grid: { color: "#1e293b" } },
            y: { min: 0, max: 100, ticks: { color: "#94a3b8" }, grid: { color: "#1e293b" } }
          },
          plugins: { legend: { labels: { color: "#e2e8f0" } } }
        }
      });
    } catch (e) {
      document.getElementById("an-meta").textContent = "Unable to load analytics data.";
    }
  }

  function exportVehicleHistoryCsv() {
    if (!activeHistoryBus) return;
    const dateStr = document.getElementById("vhDatePicker").value || getTodayIsoDate();
    const params = new URLSearchParams({
      key: activeHistoryBus.key,
      id: activeHistoryBus.id,
      fleet: activeHistoryBus.fleet,
      reg: activeHistoryBus.reg,
      date: dateStr
    });
    window.location.href = `/vehicle-history.csv?${params.toString()}`;
  }

  function applyQuickRouteFilter(val) {
    document.getElementById("routeFilter").value = val;
    renderFilteredBuses();
  }

  function syncQuickRouteDropdown(buses) {
    const sel = document.getElementById("quickRouteSelect");
    if (!sel) return;
    const currentVal = sel.value;
    const routes = Array.from(new Set(
      (buses || []).map(b => String(b.service?.line_name || "").trim()).filter(r => r && r !== "?")
    )).sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
    const opts = [`<option value="">All Routes (${routes.length})</option>`]
      .concat(routes.map(r => `<option value="${r}" ${r === currentVal ? "selected" : ""}>Route ${r}</option>`));
    sel.innerHTML = opts.join("");
  }

  // --- Stop Departure Board & Catchment Rings ---
  let activeStopObj = null;

  function haversineMeters(lat1, lon1, lat2, lon2) {
    const R = 6371000;
    const toRad = d => d * Math.PI / 180;
    const dLat = toRad(lat2 - lat1);
    const dLon = toRad(lon2 - lon1);
    const a = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
    return 2 * R * Math.asin(Math.sqrt(a));
  }

  function drawPointCatchment(lat, lon, meters) {
    L.circle([lat, lon], {
      radius: meters,
      color: meters <= 400 ? "#0284c7" : "#7c3aed",
      weight: 2,
      fillColor: meters <= 400 ? "#38bdf8" : "#a78bfa",
      fillOpacity: 0.14
    }).bindTooltip(`${meters}m Walk Catchment (~${Math.round(meters / 80)} min walk)`).addTo(catchmentLayer);
  }

  function drawStopCatchment(meters) {
    if (!activeStopObj) return;
    drawPointCatchment(activeStopObj.lat, activeStopObj.lon, meters);
  }

  function clearCatchmentRings() {
    catchmentLayer.clearLayers();
  }

  function closeStopDrawer() {
    document.getElementById("stop-drawer").style.display = "none";
  }

  async function openStopDrawer(st) {
    activeStopObj = st;
    const drawer = document.getElementById("stop-drawer");
    drawer.style.display = "flex";
    const title = `${st.name || "Bus Stop"}${st.indicator ? " (" + st.indicator + ")" : ""}`;
    document.getElementById("sd-stop-title").textContent = title;
    document.getElementById("sd-stop-sub").textContent = `ATCO ${st.atco}${st.locality ? " • " + st.locality : ""}`;

    const body = document.getElementById("sd-stop-body");
    body.innerHTML = `<div style="color:#94a3b8; font-size:12px; padding:8px;">Loading approaching buses &amp; stop departures...</div>`;

    const nearby = (cachedBuses || [])
      .filter(b => Array.isArray(b.coordinates) && b.coordinates.length >= 2)
      .map(b => {
        const dist = Math.round(haversineMeters(st.lat, st.lon, b.coordinates[1], b.coordinates[0]));
        return { bus: b, dist };
      })
      .filter(x => x.dist <= 1200)
      .sort((a, b) => a.dist - b.dist);

    let deps = [];
    try {
      const res = await fetch(`/stop-departures?atco=${encodeURIComponent(st.atco)}`);
      const data = await res.json();
      deps = data.departures || [];
    } catch (e) {}

    let html = `<div style="margin-bottom:10px; display:flex; justify-content:space-between; align-items:center;">
      <strong style="font-size:11px; color:#38bdf8; text-transform:uppercase;">Live Vehicles Within 1.2 km (${nearby.length})</strong>
      <a href="https://bustimes.org/stops/${st.atco}" target="_blank" style="color:#38bdf8; font-size:11px; font-weight:700; text-decoration:none;">bustimes.org ↗</a>
    </div>`;

    if (nearby.length === 0) {
      html += `<div class="sd-card" style="color:#94a3b8;">No tracked buses within 1.2 km right now.</div>`;
    } else {
      nearby.forEach(({ bus, dist }) => {
        const line = bus.service?.line_name || "?";
        const dest = bus.destination || "Not in service";
        const dSec = bus.delay;
        const dTxt = (dSec === null || dSec === undefined) ? "No timetable" : `${Math.round(dSec / 60) > 0 ? "+" : ""}${Math.round(dSec / 60)}m`;
        html += `<div class="sd-card" style="cursor:pointer;" onclick="map.setView([${bus.coordinates[1]}, ${bus.coordinates[0]}], 16)">
          <div style="display:flex; justify-content:space-between; align-items:center;">
            <span><span class="vh-route-pill">${line}</span> <strong>${dest}</strong></span>
            <span style="color:#38bdf8; font-weight:800; font-size:11px;">${dist}m away</span>
          </div>
          <div style="color:#94a3b8; font-size:11px; margin-top:3px;">Fleet ${bus.vehicle?.name || "Unknown"} • ${dTxt}</div>
        </div>`;
      });
    }

    html += `<div style="margin:12px 0 8px 0;"><strong style="font-size:11px; color:#38bdf8; text-transform:uppercase;">Scheduled / Expected Departures (${deps.length})</strong></div>`;
    if (deps.length === 0) {
      html += `<div class="sd-card" style="color:#94a3b8;">No live stop-use feed returned for ATCO ${st.atco}. Use the bustimes.org link above for full timetable board.</div>`;
    } else {
      deps.forEach(d => {
        html += `<div class="sd-card">
          <div style="display:flex; justify-content:space-between; align-items:center;">
            <span><span class="vh-route-pill">${d.line}</span> <strong>${d.destination}</strong></span>
            <span style="font-weight:800; color:#4ade80;">${d.expected}</span>
          </div>
          <div style="color:#94a3b8; font-size:11px; margin-top:2px;">Aimed: ${d.aimed}${d.operator ? " • " + d.operator : ""}</div>
        </div>`;
      });
    }

    body.innerHTML = html;
  }

  // --- Threshold, Bunching & Corridor Hotspots ---
  function toggleAlertsDrawer() {
    const d = document.getElementById("alerts-drawer");
    d.style.display = (d.style.display === "flex") ? "none" : "flex";
  }

  // Key East Sussex & Brighton/Hailsham/Lewes turnback & timing points for service regulation
  const TURNBACK_NODES = [
    { name: "Eastbourne Terminus Rd / Cornfield Rd", lat: 50.7685, lon: 0.2845, area: "Eastbourne" },
    { name: "Eastbourne Pier / Grand Parade", lat: 50.7666, lon: 0.2925, area: "Eastbourne" },
    { name: "Hampden Park Station / Brassey Ave", lat: 50.7936, lon: 0.2738, area: "Hampden Park" },
    { name: "Langney Shopping Centre", lat: 50.7988, lon: 0.3175, area: "Langney" },
    { name: "Sovereign Harbour / Crumbles", lat: 50.7912, lon: 0.3292, area: "Sovereign Harbour" },
    { name: "Old Town / Victoria Drive", lat: 50.7745, lon: 0.2640, area: "Old Town" },
    { name: "Polegate High Street / Station", lat: 50.8195, lon: 0.2445, area: "Polegate" },
    { name: "Hailsham High Street / Vicarage Field", lat: 50.8620, lon: 0.2565, area: "Hailsham" },
    { name: "Seaford Station / Library", lat: 50.7725, lon: 0.1018, area: "Seaford" },
    { name: "Newhaven Town / South Way", lat: 50.7938, lon: 0.0485, area: "Newhaven" },
    { name: "Peacehaven Meridian Centre", lat: 50.7955, lon: 0.0025, area: "Peacehaven" },
    { name: "Lewes Bus Station / Friars Walk", lat: 50.8715, lon: 0.0115, area: "Lewes" },
    { name: "Brighton Old Steine / Churchill Sq", lat: 50.8220, lon: -0.1375, area: "Brighton" },
    { name: "Bexhill Devonshire Square", lat: 50.8405, lon: 0.4715, area: "Bexhill" },
    { name: "Hastings Station / Harold Place", lat: 50.8555, lon: 0.5775, area: "Hastings" }
  ];

  function findNearestTurnback(lat, lon) {
    let best = TURNBACK_NODES[0];
    let bestDist = Infinity;
    TURNBACK_NODES.forEach(n => {
      const d = haversineMeters(lat, lon, n.lat, n.lon);
      if (d < bestDist) {
        bestDist = d;
        best = n;
      }
    });
    return { node: best, distMeters: Math.round(bestDist) };
  }

  function previewRegulationPlan(busLat, busLon, targetLat, targetLon, label) {
    regulationLayer.clearLayers();
    const pts = [[busLat, busLon], [targetLat, targetLon]];
    L.polyline(pts, {
      color: "#38bdf8",
      weight: 4,
      dashArray: "8, 8",
      opacity: 0.95
    }).bindTooltip(label, { permanent: true, direction: "center" }).addTo(regulationLayer);

    L.circleMarker([targetLat, targetLon], {
      radius: 8,
      color: "#ffffff",
      weight: 2,
      fillColor: "#0284c7",
      fillOpacity: 0.95
    }).bindPopup(`<strong>Suggested Turnback / Restart Point</strong><br>${label}`).addTo(regulationLayer).openPopup();

    map.fitBounds(L.latLngBounds(pts).pad(0.35));
  }

  function clearRegulationPreview() {
    regulationLayer.clearLayers();
  }

  async function acceptRegulationPlan(routeRef, summaryText) {
    const params = new URLSearchParams({
      action: "add",
      category: "Regulation Order",
      ref: routeRef,
      text: summaryText
    });
    await fetch(`/shift-notes?${params.toString()}`);
    const d = document.getElementById("shift-drawer");
    d.style.display = "flex";
    loadShiftNotes();
  }

  window.__regPlans = [];

  function computeLiveAlertsAndHotspots(buses) {
    const alerts = [];
    const plans = [];
    const routeStats = {};
    const valid = (buses || []).filter(b => Array.isArray(b.coordinates) && b.coordinates.length >= 2);

    // Group vehicles by route & destination to inspect headways and follower availability
    const serviceGroups = {};
    valid.forEach(b => {
      const line = String(b.service?.line_name || "?").trim();
      const dest = String(b.destination || "Unknown").trim();
      if (line && line !== "?") {
        const gKey = `${line}__${dest}`;
        (serviceGroups[gKey] = serviceGroups[gKey] || []).push(b);
      }
    });

    valid.forEach(b => {
      const line = String(b.service?.line_name || "?").trim();
      const dest = b.destination || "Unknown";
      const fleet = b.vehicle?.name || "Unknown";
      const d = b.delay;
      const lat = b.coordinates[1], lon = b.coordinates[0];
      const meta = extractTimetableMeta(b);

      if (line && line !== "?") {
        const rs = routeStats[line] || { line, total: 0, delayed: 0, maxDelayMin: 0, sumDelayMin: 0, timed: 0 };
        rs.total++;
        if (d !== null && d !== undefined) {
          const mins = d / 60;
          rs.timed++;
          rs.sumDelayMin += mins;
          if (mins > rs.maxDelayMin) rs.maxDelayMin = mins;
          if (d > 359) rs.delayed++;
        }
        routeStats[line] = rs;
      }

      if (d !== null && d !== undefined) {
        const lateMins = Math.round(d / 60);
        if (d > 600) {
          alerts.push({
            type: "severe",
            badge: "SEVERE +10m",
            chipClass: "chip-severe",
            title: `Route ${line} → ${dest} (+${lateMins} min)`,
            sub: `Fleet ${fleet} exceeding 10m late threshold`,
            lat, lon
          });

          // Build Operational Service Regulation Recommendation
          const peers = (serviceGroups[`${line}__${dest}`] || []).filter(p => getBusKey(p) !== getBusKey(b));
          const nearestPeer = peers
            .map(p => ({ p, dist: Math.round(haversineMeters(lat, lon, p.coordinates[1], p.coordinates[0])) }))
            .sort((a, c) => a.dist - c.dist)[0];

          const tb = findNearestTurnback(lat, lon);
          const hasCloseFollower = nearestPeer && nearestPeer.dist <= 2200;

          if (lateMins >= 15 || hasCloseFollower) {
            const actionType = lateMins >= 18
              ? "CURTAIL / SHORT-TURN & RESTART ON TIME"
              : "CURTAIL AT SAFE TURNBACK & RUN LIGHT TO RESTART";
            const followerNote = hasCloseFollower
              ? `Follower ${nearestPeer.p.vehicle?.name || "bus"} is ${nearestPeer.dist}m behind to lift remaining passengers.`
              : `Transfer passengers at ${tb.node.name} (${tb.distMeters}m away) onto next departure.`;
            const orderText = `Route ${line} (${fleet}${meta.blockRef ? ", Block " + meta.blockRef : ""}) running +${lateMins}m late: Terminate/short-turn at ${tb.node.name}, transfer pax, and run light / hold to restart next scheduled trip on time.`;

            plans.push({
              severity: "HIGH",
              color: "#dc2626",
              badge: actionType,
              route: `Route ${line}`,
              fleet,
              headline: `Terminate ${fleet} at ${tb.node.name} & restart next working on time`,
              rationale: `+${lateMins}m behind schedule; completing full outer loop risks cascading late return.${meta.blockRef ? " Protects Block " + meta.blockRef + " changeover." : ""} ${followerNote}`,
              busLat: lat, busLon: lon,
              targetLat: tb.node.lat, targetLon: tb.node.lon,
              targetName: tb.node.name,
              orderText
            });
          } else {
            const orderText = `Route ${line} (${fleet}) running +${lateMins}m late: Express / omit unrequested stops if empty, or short-turn at ${tb.node.name} if delay reaches +15m.`;
            plans.push({
              severity: "MED",
              color: "#ea580c",
              badge: "RECOVERY / EXPRESS MONITOR",
              route: `Route ${line}`,
              fleet,
              headline: `Monitor ${fleet} (+${lateMins}m) — prepare turnback at ${tb.node.name}`,
              rationale: `Currently ${tb.distMeters}m from ${tb.node.name}. If delay exceeds +15m before outer terminus, curtail and restart return working on schedule.`,
              busLat: lat, busLon: lon,
              targetLat: tb.node.lat, targetLon: tb.node.lon,
              targetName: tb.node.name,
              orderText
            });
          }
        } else if (d < -59) {
          const earlyMins = Math.round(Math.abs(d) / 60);
          alerts.push({
            type: "early",
            badge: "EARLY",
            chipClass: "chip-early",
            title: `Route ${line} → ${dest} (${earlyMins} min early)`,
            sub: `Fleet ${fleet} running ahead of Doc 14 window`,
            lat, lon
          });
          const tb = findNearestTurnback(lat, lon);
          plans.push({
            severity: "HIGH",
            color: "#f59e0b",
            badge: "HOLD AT TIMING POINT (DOC 14)",
            route: `Route ${line}`,
            fleet,
            headline: `Instruct ${fleet} to hold ${earlyMins}m at next Timing Point (PTP)`,
            rationale: `Running ${earlyMins}m early breaches Statutory Doc 14 (-59s limit) and risks Traffic Commissioner s.155 penalty. Hold at nearest safe timing point (${tb.node.name}) until scheduled departure.`,
            busLat: lat, busLon: lon,
            targetLat: tb.node.lat, targetLon: tb.node.lon,
            targetName: tb.node.name,
            orderText: `Route ${line} (${fleet}) running ${earlyMins}m early: Instruct driver to hold at next Timing Point (PTP) until scheduled departure time to restore Doc 14 compliance.`
          });
        }
      }
    });

    // Pairwise route bunching (< 350m apart on same route & destination)
    for (let i = 0; i < valid.length; i++) {
      for (let j = i + 1; j < valid.length; j++) {
        const a = valid[i], b = valid[j];
        const la = String(a.service?.line_name || "").trim();
        const lb = String(b.service?.line_name || "").trim();
        if (!la || la === "?" || la !== lb) continue;
        if ((a.destination || "") !== (b.destination || "")) continue;
        const dist = Math.round(haversineMeters(a.coordinates[1], a.coordinates[0], b.coordinates[1], b.coordinates[0]));
        if (dist <= 350) {
          const fA = a.vehicle?.name || "Lead Bus";
          const fB = b.vehicle?.name || "Following Bus";
          alerts.push({
            type: "bunch",
            badge: "BUNCHING",
            chipClass: "chip-bunch",
            title: `Route ${la} → ${a.destination || ""} (${dist}m apart)`,
            sub: `${fA} & ${fB} bunched`,
            lat: a.coordinates[1],
            lon: a.coordinates[0]
          });

          const tb = findNearestTurnback(a.coordinates[1], a.coordinates[0]);
          const leadDelay = Math.round((a.delay || 0) / 60);
          plans.push({
            severity: "HIGH",
            color: "#7c3aed",
            badge: "HEADWAY SPACING / OVERHAUL",
            route: `Route ${la}`,
            fleet: `${fA} + ${fB}`,
            headline: `Regulate headway: Leapfrog ${fA} or hold ${fB} 3–4 mins`,
            rationale: `${fA} (${leadDelay > 0 ? "+" + leadDelay + "m" : "on time"}) and ${fB} are ${dist}m apart on Route ${la}. Have ${fA} run express / drop-off only to clear heavy stops while ${fB} picks up, or short-turn ${fA} at ${tb.node.name} to plug the return headway gap.`,
            busLat: a.coordinates[1], busLon: a.coordinates[0],
            targetLat: tb.node.lat, targetLon: tb.node.lon,
            targetName: tb.node.name,
            orderText: `Route ${la} bunching (${fA} & ${fB}, ${dist}m apart): Regulate headway — run lead bus ${fA} drop-off only / short-turn at ${tb.node.name} and hold follower ${fB} 3 mins at timing point to restore even interval.`
          });
        }
      }
    }

    window.__regPlans = plans;

    const btn = document.getElementById("alertsBtn");
    if (btn) {
      btn.textContent = `⚠️ Alerts: ${alerts.length}`;
      btn.classList.toggle("has-alerts", alerts.length > 0);
    }

    const body = document.getElementById("alerts-body");
    if (!body) return;

    const hotspots = Object.values(routeStats)
      .filter(r => r.delayed > 0 || r.maxDelayMin >= 5)
      .sort((a, b) => b.maxDelayMin - a.maxDelayMin)
      .slice(0, 6);

    let html = `<div style="margin-bottom:8px; display:flex; justify-content:space-between; align-items:center;">
      <strong style="font-size:11px; color:#38bdf8; text-transform:uppercase;">Suggested Controller Arrangements (${plans.length})</strong>
      <button class="btn" style="padding:2px 7px; font-size:10px;" onclick="clearRegulationPreview()">Clear Map Line</button>
    </div>`;

    if (plans.length === 0) {
      html += `<div class="sd-card" style="color:#4ade80;">✅ No service regulation interventions required — all tracked services are operating within headway and Doc 14 tolerances.</div>`;
    } else {
      plans.slice(0, 15).forEach((pl, idx) => {
        const safeRef = `${pl.route} (${pl.fleet})`.replace(/'/g, "\'");
        const safeOrder = pl.orderText.replace(/'/g, "\'");
        html += `<div class="sd-card" style="border-left:4px solid ${pl.color};">
          <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:4px;">
            <span class="alert-chip" style="background:${pl.color}; color:#fff;">${pl.badge}</span>
            <span style="font-size:11px; font-weight:800; color:#38bdf8;">${pl.route} • ${pl.fleet}</span>
          </div>
          <div style="font-weight:800; font-size:12px; color:#f8fafc; margin-bottom:4px;">${pl.headline}</div>
          <div style="color:#cbd5e1; font-size:11px; line-height:1.4; margin-bottom:7px;">${pl.rationale}</div>
          <div style="display:flex; gap:6px; flex-wrap:wrap;">
            <button class="btn" style="padding:3px 8px; font-size:10px; border-color:#38bdf8; color:#38bdf8;" onclick="previewRegulationPlan(${pl.busLat}, ${pl.busLon}, ${pl.targetLat}, ${pl.targetLon}, '${pl.route} → ${pl.targetName.replace(/'/g, "\'")}')">🗺️ Preview Turnback</button>
            <button class="btn" style="padding:3px 8px; font-size:10px; background:#0284c7; border-color:#38bdf8; color:#fff;" onclick="acceptRegulationPlan('${safeRef}', '${safeOrder}')">✓ Log Order to Shift Log</button>
          </div>
        </div>`;
      });
    }

    html += `<div style="margin:12px 0 8px 0;"><strong style="font-size:11px; color:#38bdf8; text-transform:uppercase;">Live Service Alerts (${alerts.length})</strong></div>`;
    if (alerts.length === 0) {
      html += `<div class="sd-card" style="color:#94a3b8;">No active alerts in current map bounds.</div>`;
    } else {
      alerts.slice(0, 20).forEach(al => {
        html += `<div class="sd-card" style="cursor:pointer;" onclick="map.setView([${al.lat}, ${al.lon}], 16)">
          <div style="margin-bottom:3px;"><span class="alert-chip ${al.chipClass}">${al.badge}</span><strong>${al.title}</strong></div>
          <div style="color:#94a3b8; font-size:11px;">${al.sub}</div>
        </div>`;
      });
    }

    html += `<div style="margin:12px 0 8px 0;"><strong style="font-size:11px; color:#38bdf8; text-transform:uppercase;">Route Delay Hotspots (${hotspots.length})</strong></div>`;
    if (hotspots.length === 0) {
      html += `<div class="sd-card" style="color:#94a3b8;">No delayed route corridors right now.</div>`;
    } else {
      hotspots.forEach(h => {
        const avgM = h.timed ? (h.sumDelayMin / h.timed).toFixed(1) : "0.0";
        html += `<div class="sd-card" style="cursor:pointer;" onclick="applyQuickRouteFilter('${h.line}')">
          <div style="display:flex; justify-content:space-between;">
            <strong>Route ${h.line}</strong>
            <span style="color:#fb923c; font-weight:800;">Peak +${Math.round(h.maxDelayMin)}m</span>
          </div>
          <div style="color:#94a3b8; font-size:11px;">${h.delayed} of ${h.total} buses &gt;5m late • Mean ${avgM}m</div>
        </div>`;
      });
    }
    body.innerHTML = html;
  }

  // --- Persistent Shift Handover Log ---
  function toggleShiftLogDrawer() {
    const d = document.getElementById("shift-drawer");
    const open = d.style.display !== "flex";
    d.style.display = open ? "flex" : "none";
    if (open) loadShiftNotes();
  }

  async function loadShiftNotes() {
    const body = document.getElementById("shift-body");
    try {
      const res = await fetch("/shift-notes?action=list");
      const data = await res.json();
      const notes = data.notes || [];
      if (!notes.length) {
        body.innerHTML = `<div class="sd-card" style="color:#94a3b8;">No shift notes logged yet. Record diversions, closures, or rail replacement updates above.</div>`;
        return;
      }
      body.innerHTML = notes.map(n => `
        <div class="sd-card" style="opacity:${n.resolved ? "0.55" : "1"};">
          <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:4px;">
            <span>
              <span class="vh-route-pill" style="background:${n.resolved ? "#475569" : "#0284c7"};">${n.category}</span>
              ${n.route_or_stop ? `<strong style="margin-left:5px;">${n.route_or_stop}</strong>` : ""}
            </span>
            <span style="font-size:10px; color:#94a3b8;">${n.created_at}</span>
          </div>
          <div style="margin-bottom:6px; line-height:1.4;">${n.note_text}</div>
          <div style="display:flex; gap:6px;">
            <button class="btn" style="padding:2px 7px; font-size:10px;" onclick="mutateShiftNote('toggle', ${n.id})">${n.resolved ? "Reopen" : "Mark Resolved"}</button>
            <button class="btn" style="padding:2px 7px; font-size:10px; color:#f87171;" onclick="mutateShiftNote('delete', ${n.id})">Delete</button>
          </div>
        </div>
      `).join("");
    } catch (e) {
      body.innerHTML = `<div class="sd-card" style="color:#94a3b8;">Unable to load shift log.</div>`;
    }
  }

  async function submitShiftNote() {
    const cat = document.getElementById("shiftCat").value;
    const ref = document.getElementById("shiftRef").value;
    const txt = document.getElementById("shiftText").value;
    if (!txt.trim()) return;
    document.getElementById("shiftText").value = "";
    const params = new URLSearchParams({ action: "add", category: cat, ref, text: txt });
    await fetch(`/shift-notes?${params.toString()}`);
    loadShiftNotes();
  }

  async function mutateShiftNote(action, id) {
    await fetch(`/shift-notes?action=${action}&id=${id}`);
    loadShiftNotes();
  }

  // --- Snapshot Replay Scrubber ---
  let replayModeActive = false;
  let replayTimeStr = "";
  let replayFramesList = [];

  async function toggleReplayBar() {
    const bar = document.getElementById("replay-bar");
    const open = bar.style.display !== "block";
    bar.style.display = open ? "block" : "none";
    if (open) {
      try {
        const res = await fetch(`/replay/frames?date=${getTodayIsoDate()}`);
        const data = await res.json();
        replayFramesList = data.frames || [];
        const slider = document.getElementById("replaySlider");
        if (replayFramesList.length > 0) {
          slider.min = 0;
          slider.max = replayFramesList.length - 1;
          slider.value = replayFramesList.length - 1;
          document.getElementById("replayMeta").textContent = `${replayFramesList.length} snapshots archived today (${replayFramesList[0].recorded_at} → ${replayFramesList[replayFramesList.length - 1].recorded_at}). Drag slider to scrub.`;
        } else {
          slider.min = 0;
          slider.max = 0;
          document.getElementById("replayMeta").textContent = "No replay snapshots recorded yet today — snapshots save automatically every minute.";
        }
      } catch (e) {}
    } else {
      exitReplayMode();
    }
  }

  async function scrubReplayFrame(idx) {
    const frame = replayFramesList[Number(idx)];
    if (!frame) return;
    replayModeActive = true;
    autoRefreshEnabled = false;
    document.getElementById("refreshToggle").textContent = "Replay";
    document.getElementById("refreshToggle").classList.add("active-delay");
    try {
      const res = await fetch(`/replay/frame?id=${frame.id}`);
      const data = await res.json();
      replayTimeStr = data.recorded_at || frame.recorded_at;
      document.getElementById("replayTimeLabel").textContent = `Snapshot @ ${replayTimeStr}`;
      cachedBuses = data.buses || [];
      renderFilteredBuses();
    } catch (e) {}
  }

  function exitReplayMode() {
    replayModeActive = false;
    replayTimeStr = "";
    document.getElementById("replay-bar").style.display = "none";
    document.getElementById("replayTimeLabel").textContent = "Live Mode";
    autoRefreshEnabled = true;
    refreshCountdown = 15;
    const btn = document.getElementById("refreshToggle");
    btn.textContent = "Auto: 15s";
    btn.classList.remove("active-delay");
    updateBuses();
  }
</script>
</body>
</html>""".replace("__CUSTOM_LOGO__", CUSTOM_LOGO_DATA_URI)

def record_replay_frame(buses):
    init_analytics_db()
    if not isinstance(buses, list) or not buses:
        return
    now = datetime.now()
    service_date = now.strftime("%Y-%m-%d")
    now_ts = time.time()
    with ANALYTICS_DB_LOCK:
        conn = get_analytics_conn()
        last = conn.execute(
            "SELECT ts FROM replay_frames WHERE service_date = ? ORDER BY id DESC LIMIT 1",
            (service_date,),
        ).fetchone()
        if last and (now_ts - float(last["ts"])) < 58:
            conn.close()
            return
        compact = []
        for b in buses:
            coords = b.get("coordinates")
            if not coords or len(coords) < 2:
                continue
            v = b.get("vehicle") or {}
            svc = b.get("service") or {}
            compact.append({
                "coordinates": coords,
                "heading": b.get("heading"),
                "delay": b.get("delay"),
                "destination": b.get("destination"),
                "service": {"line_name": svc.get("line_name")},
                "vehicle": {"id": v.get("id"), "name": v.get("name"), "reg": v.get("reg")},
            })
        conn.execute(
            "INSERT INTO replay_frames (service_date, recorded_at, ts, buses_json) VALUES (?, ?, ?, ?)",
            (service_date, now.strftime("%H:%M:%S"), now_ts, json.dumps(compact)),
        )
        cutoff = now_ts - (7 * 86400)
        conn.execute("DELETE FROM replay_frames WHERE ts < ?", (cutoff,))
        conn.commit()
        conn.close()


def get_replay_frames_for_date(service_date: str):
    init_analytics_db()
    if not service_date:
        service_date = datetime.now().strftime("%Y-%m-%d")
    conn = get_analytics_conn()
    rows = conn.execute(
        "SELECT id, recorded_at, ts FROM replay_frames WHERE service_date = ? ORDER BY ts ASC",
        (service_date,),
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_replay_frame_buses(frame_id: int):
    init_analytics_db()
    conn = get_analytics_conn()
    row = conn.execute("SELECT recorded_at, buses_json FROM replay_frames WHERE id = ?", (frame_id,)).fetchone()
    conn.close()
    if not row:
        return {"recorded_at": "", "buses": []}
    return {"recorded_at": row["recorded_at"], "buses": json.loads(row["buses_json"])}


def get_shift_notes():
    init_analytics_db()
    conn = get_analytics_conn()
    rows = conn.execute(
        "SELECT id, created_at, category, route_or_stop, note_text, resolved FROM control_shift_notes ORDER BY resolved ASC, id DESC LIMIT 100"
    ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def add_shift_note(category: str, route_or_stop: str, note_text: str):
    init_analytics_db()
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M")
    with ANALYTICS_DB_LOCK:
        conn = get_analytics_conn()
        conn.execute(
            "INSERT INTO control_shift_notes (created_at, ts, category, route_or_stop, note_text, resolved) VALUES (?, ?, ?, ?, ?, 0)",
            (now_str, time.time(), category.strip() or "General", route_or_stop.strip(), note_text.strip()),
        )
        conn.commit()
        conn.close()


def toggle_shift_note(note_id: int):
    init_analytics_db()
    with ANALYTICS_DB_LOCK:
        conn = get_analytics_conn()
        conn.execute("UPDATE control_shift_notes SET resolved = CASE WHEN resolved = 0 THEN 1 ELSE 0 END WHERE id = ?", (note_id,))
        conn.commit()
        conn.close()


def delete_shift_note(note_id: int):
    init_analytics_db()
    with ANALYTICS_DB_LOCK:
        conn = get_analytics_conn()
        conn.execute("DELETE FROM control_shift_notes WHERE id = ?", (note_id,))
        conn.commit()
        conn.close()


def fetch_stop_departures(atco: str):
    """Fetches live/scheduled departures from bustimes.org JSON API for an ATCO code."""
    if not atco:
        return []
    urls = [
        f"https://bustimes.org/api/stopuses/?stop={urllib.parse.quote(atco)}&limit=20",
        f"https://bustimes.org/stops/{urllib.parse.quote(atco)}.json",
    ]
    for url in urls:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "EastSussexControlRoom/1.0", "Accept": "application/json"})
            raw = urllib.request.urlopen(req, timeout=8).read().decode("utf-8", errors="replace")
            data = json.loads(raw)
            items = data.get("results") if isinstance(data, dict) else (data if isinstance(data, list) else [])
            if items:
                deps = []
                for it in items[:15]:
                    svc = it.get("service") or {}
                    line = str(it.get("line_name") or svc.get("line_name") or it.get("route") or "?").strip()
                    dest = str(it.get("destination") or it.get("headsign") or "Scheduled Service").strip()
                    aimed = str(it.get("aimed_departure_time") or it.get("departure_time") or it.get("datetime") or "").strip()
                    expected = str(it.get("expected_departure_time") or it.get("expected") or "").strip()
                    if "T" in aimed:
                        aimed = aimed.split("T", 1)[1][:5]
                    if "T" in expected:
                        expected = expected.split("T", 1)[1][:5]
                    deps.append({
                        "line": line,
                        "destination": dest,
                        "aimed": aimed or "--:--",
                        "expected": expected or aimed or "--:--",
                        "operator": str(it.get("operator") or svc.get("operator") or "").strip(),
                    })
                return deps
        except Exception:
            pass
    return []


class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/analytics/data"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            season = (qs.get("season") or ["ALL"])[0]
            day_type = (qs.get("day_type") or ["ALL"])[0]
            payload = get_analytics_payload(season=season, day_type=day_type)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(payload).encode("utf-8"))
        elif self.path.startswith("/analytics/export.csv"):
            init_analytics_db()
            conn = get_analytics_conn()
            rows = conn.execute("SELECT * FROM telemetry_snapshots ORDER BY id ASC").fetchall()
            conn.close()
            buf = io.StringIO()
            if rows:
                writer = csv.writer(buf)
                writer.writerow(rows[0].keys())
                for r in rows:
                    writer.writerow([r[k] for k in r.keys()])
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", "attachment; filename=east_sussex_bus_traffic_kpis.csv")
            self.end_headers()
            self.wfile.write(buf.getvalue().encode("utf-8"))
        elif self.path == "/health":
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(b"OK")
        elif self.path.startswith("/vehicles"):
            qs = self.path.split("?", 1)[1] if "?" in self.path else ""
            req = urllib.request.Request(f"https://bustimes.org/vehicles.json?{qs}", headers={"User-Agent": "Mozilla/5.0"})
            data = urllib.request.urlopen(req, timeout=15).read()
            try:
                record_vehicles_batch(json.loads(data.decode("utf-8")))
            except Exception:
                pass
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(data)
        elif self.path.startswith("/geocode"):
            global LAST_NOMINATIM_TS
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            q = (qs.get("q") or [""])[0].strip()
            results = []
            if q:
                ql = q.lower()
                # 1. Instant local NaPTAN stop/station matches first
                for st in NAPTAN_STOPS:
                    hay = f"{st.get('name','')} {st.get('indicator','')} {st.get('street','')} {st.get('locality','')} {st.get('atco','')}".lower()
                    if ql in hay:
                        label_parts = [st.get("name", "Stop")]
                        if st.get("indicator"):
                            label_parts.append(f"({st['indicator']})")
                        if st.get("locality"):
                            label_parts.append(f"— {st['locality']}")
                        results.append({
                            "label": " ".join(label_parts),
                            "subtitle": f"NaPTAN Stop • ATCO {st.get('atco','')}",
                            "lat": st["lat"],
                            "lon": st["lon"],
                            "kind": "stop",
                            "atco": st.get("atco", "")
                        })
                        if len(results) >= 4:
                            break

                # 2. Cached Nominatim place/address/postcode search (explicit submit only, no autocomplete)
                cache_key = ql
                cached_nom = None
                with GEOCODE_LOCK:
                    entry = GEOCODE_CACHE.get(cache_key)
                    if entry and (time.time() - entry["ts"]) < 86400:
                        cached_nom = entry["items"]

                if cached_nom is None:
                    nom_items = []
                    with GEOCODE_LOCK:
                        now_t = time.time()
                        wait_s = 1.05 - (now_t - LAST_NOMINATIM_TS)
                        if wait_s > 0:
                            time.sleep(wait_s)
                        LAST_NOMINATIM_TS = time.time()
                        try:
                            nom_url = (
                                "https://nominatim.openstreetmap.org/search?format=json&limit=6"
                                "&countrycodes=gb&viewbox=-0.35,51.15,0.85,50.70&bounded=0&q="
                                + urllib.parse.quote(q)
                            )
                            req = urllib.request.Request(
                                nom_url,
                                headers={
                                    "User-Agent": "EastSussexControlRoom/1.0 (local-control-room-app)",
                                    "Accept": "application/json",
                                },
                            )
                            raw = urllib.request.urlopen(req, timeout=8).read().decode("utf-8", errors="replace")
                            parsed = json.loads(raw)
                            if isinstance(parsed, list):
                                for item in parsed:
                                    try:
                                        lat_v = float(item["lat"])
                                        lon_v = float(item["lon"])
                                    except (KeyError, ValueError, TypeError):
                                        continue
                                    disp = str(item.get("display_name") or q)
                                    parts = [p.strip() for p in disp.split(",") if p.strip()]
                                    short_title = parts[0] if parts else q
                                    sub_title = ", ".join(parts[1:4]) if len(parts) > 1 else "Place / Address"
                                    nom_items.append({
                                        "label": short_title,
                                        "subtitle": sub_title,
                                        "lat": lat_v,
                                        "lon": lon_v,
                                        "kind": "place",
                                    })
                        except Exception:
                            nom_items = []
                        GEOCODE_CACHE[cache_key] = {"ts": time.time(), "items": nom_items}
                    cached_nom = nom_items

                results.extend(cached_nom)

            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"results": results[:8]}).encode("utf-8"))
        elif self.path.startswith("/stop-departures"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            atco = (qs.get("atco") or [""])[0].strip()
            deps = fetch_stop_departures(atco)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"atco": atco, "departures": deps}).encode("utf-8"))
        elif self.path.startswith("/vehicle-history.csv"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            vkey = (qs.get("key") or [""])[0]
            vid = (qs.get("id") or [""])[0]
            fname = (qs.get("fleet") or [""])[0]
            reg = (qs.get("reg") or [""])[0]
            sdate = (qs.get("date") or [datetime.now().strftime("%Y-%m-%d")])[0]
            payload = get_vehicle_history_payload(vkey, vid, fname, reg, sdate)
            trips = payload["local_trips"] if payload["local_trips"] else payload["remote_trips"]
            buf = io.StringIO()
            w = csv.writer(buf)
            w.writerow(["service_date", "fleet_name", "reg", "line_name", "destination", "block_ref", "journey_ref", "aimed_dep", "first_seen", "last_seen", "max_delay_sec", "pings", "source"])
            for t in trips:
                w.writerow([
                    sdate, fname, reg, t.get("line_name", ""), t.get("destination", ""),
                    t.get("block_ref", ""), t.get("journey_ref", ""), t.get("aimed_dep", ""),
                    t.get("first_seen", ""), t.get("last_seen", ""), t.get("max_delay_sec", ""),
                    t.get("pings", ""), t.get("source", "")
                ])
            safe_name = "".join(c if c.isalnum() or c in "-_" else "_" for c in (fname or vkey or "vehicle"))
            self.send_response(200)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", f"attachment; filename={safe_name}_{sdate}_duties.csv")
            self.end_headers()
            self.wfile.write(buf.getvalue().encode("utf-8"))
        elif self.path.startswith("/replay/frames"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            sdate = (qs.get("date") or [datetime.now().strftime("%Y-%m-%d")])[0]
            frames = get_replay_frames_for_date(sdate)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"service_date": sdate, "frames": frames}).encode("utf-8"))
        elif self.path.startswith("/replay/frame"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            fid = int((qs.get("id") or ["0"])[0] or 0)
            frame_data = get_replay_frame_buses(fid)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(frame_data).encode("utf-8"))
        elif self.path.startswith("/shift-notes"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            action = (qs.get("action") or ["list"])[0]
            if action == "add":
                cat = (qs.get("category") or ["General"])[0]
                ref = (qs.get("ref") or [""])[0]
                txt = (qs.get("text") or [""])[0]
                if txt.strip():
                    add_shift_note(cat, ref, txt)
            elif action == "toggle":
                nid = int((qs.get("id") or ["0"])[0] or 0)
                if nid:
                    toggle_shift_note(nid)
            elif action == "delete":
                nid = int((qs.get("id") or ["0"])[0] or 0)
                if nid:
                    delete_shift_note(nid)
            notes = get_shift_notes()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"notes": notes}).encode("utf-8"))
        elif self.path.startswith("/vehicle-history"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            vkey = (qs.get("key") or [""])[0]
            vid = (qs.get("id") or [""])[0]
            fname = (qs.get("fleet") or [""])[0]
            reg = (qs.get("reg") or [""])[0]
            sdate = (qs.get("date") or [datetime.now().strftime("%Y-%m-%d")])[0]
            payload = get_vehicle_history_payload(vkey, vid, fname, reg, sdate)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(payload).encode("utf-8"))
        elif self.path.startswith("/trail"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            key = (qs.get("key") or [""])[0]
            with TRAILS_LOCK:
                pts = list(VEHICLE_TRAILS.get(key, []))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(pts).encode("utf-8"))
        elif self.path.startswith("/naptan"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            s, w, n, e = float(qs["s"][0]), float(qs["w"][0]), float(qs["n"][0]), float(qs["e"][0])
            matching = [st for st in NAPTAN_STOPS if s <= st["lat"] <= n and w <= st["lon"] <= e][:700]
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(matching).encode("utf-8"))
        elif self.path.startswith("/traffic-tile/"):
            tile_subpath = self.path[len("/traffic-tile/"):].split("?", 1)[0]
            if not TOMTOM_KEY:
                self.send_response(204)
                self.end_headers()
                return
            try:
                tt_url = f"https://api.tomtom.com/traffic/map/4/tile/flow/relative0/{tile_subpath}?key={TOMTOM_KEY}&tileSize=256"
                req = urllib.request.Request(tt_url, headers={"User-Agent": "Mozilla/5.0"})
                tile_bytes = urllib.request.urlopen(req, timeout=10).read()
                self.send_response(200)
                self.send_header("Content-Type", "image/png")
                self.send_header("Cache-Control", "public, max-age=60")
                self.end_headers()
                self.wfile.write(tile_bytes)
            except Exception:
                self.send_response(204)
                self.end_headers()
        elif self.path.startswith("/roadworks"):
            if not TOMTOM_KEY:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"incidents":[]}')
                return
            try:
                fields = urllib.parse.quote("{incidents{type,geometry{type,coordinates},properties{iconCategory,events{description},from,to,delay}}}")
                tt_url = f"https://api.tomtom.com/traffic/services/5/incidentDetails?key={TOMTOM_KEY}&bbox=-0.15,50.73,0.45,50.95&fields={fields}"
                req = urllib.request.Request(tt_url, headers={"User-Agent": "Mozilla/5.0"})
                inc_bytes = urllib.request.urlopen(req, timeout=12).read()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(inc_bytes)
            except Exception:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"incidents":[]}')
        else:
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(HTML.encode("utf-8"))

    def log_message(self, *args):
        pass

if __name__ == "__main__":
    init_analytics_db()
    threading.Thread(target=load_official_naptan_stops, daemon=True).start()
    threading.Thread(target=background_vehicle_tracker, daemon=True).start()
    port = int(os.environ.get("PORT", 5100))
    print(f"Cloud Web Server listening on 0.0.0.0:{port}", flush=True)
    with ThreadingHTTPServer(("0.0.0.0", port), Handler) as httpd:
        httpd.serve_forever()
