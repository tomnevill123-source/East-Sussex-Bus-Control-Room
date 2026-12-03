import urllib.request
import urllib.parse
import json
import csv
import io
import os
import base64
import glob
import threading
import http.server
import socketserver

NAPTAN_STOPS = []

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

HTML = """<!DOCTYPE html>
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
      padding: 6px 10px; border-radius: 6px; font-size: 12px; width: 185px; outline: none;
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
      width: 15px; height:
