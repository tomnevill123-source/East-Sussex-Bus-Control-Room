<!DOCTYPE html>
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
  </style>
</head>
<body>

<div id="toolbar">
  <div class="brand-box" id="brandBox"></div>
  <div class="divider"></div>
  <input type="text" id="routeFilter" placeholder="Filter route / fleet / block..." oninput="renderFilteredBuses()" />
  <button id="delayToggle" class="btn" onclick="toggleDelayedOnly()">Delayed Only (+5m)</button>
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

<div id="map"></div>

<script>
  const CUSTOM_LOGO = "__CUSTOM_LOGO__";
  const TOMTOM_KEY = "kXIoXvUWWPGJmSLSRh7nPxcclDX34jEH";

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
  const voyagerMap = L.tileLayer("https://{s}.basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}{r}.png", { subdomains: "abcd", maxZoom: 20, attribution: "&copy; OpenStreetMap &copy; CARTO" });
  const positronLight = L.tileLayer("https://{s}.basemaps.cartocdn.com/light_all/{z}/{x}/{y}{r}.png", { subdomains: "abcd", maxZoom: 20, attribution: "&copy; OpenStreetMap &copy; CARTO" });
  const darkMatter = L.tileLayer("https://{s}.basemaps.cartocdn.com/dark_all/{z}/{x}/{y}{r}.png", { subdomains: "abcd", maxZoom: 20, attribution: "&copy; OpenStreetMap &copy; CARTO" });
  const satelliteMap = L.tileLayer("
