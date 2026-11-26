/**
 * Water Tank Monitoring System — Render-ready, zero-dependency
 * ------------------------------------------------------------------
 *  - Binds 0.0.0.0:$PORT (Render requirement)
 *  - Self-pings RENDER_EXTERNAL_URL every 10 min (anti-sleep)
 *  - ESP32 API:   POST /api/telemetry
 *                 GET  /api/device/commands
 *                 POST /api/device/ack
 *  - UI API:      GET  /api/state, /api/health, /api/stream (SSE)
 *                 POST /api/control
 * ------------------------------------------------------------------
 *  Env vars on Render:  API_KEY, CAPACITY_L, OFFLINE_MS
 */
'use strict';

const http   = require('http');
const https  = require('https');
const crypto = require('crypto');

/* ----------------------------- Config ----------------------------- */
const PORT       = process.env.PORT || 3000;
const HOST       = '0.0.0.0';
const API_KEY    = process.env.API_KEY || 'dev-key-change-me';
const CAPACITY_L = Number(process.env.CAPACITY_L || 1000);
const OFFLINE_MS = Number(process.env.OFFLINE_MS || 15000);
const SELF_URL   = process.env.RENDER_EXTERNAL_URL || '';

/* ----------------------------- State ------------------------------ */
const state = {
  deviceId: null, fw: null, online: false, lastSeen: null,
  levelPct: null, volumeL: null, capacityL: CAPACITY_L,
  rssi: null, uptimeS: null,
  pump: 'off', valve: 'closed', mode: 'auto', updatedAt: null
};

const history     = [];
const HISTORY_MAX = 180;
let   commands    = [];
const commandLog  = [];
const LOG_MAX     = 50;
const clients     = new Set();

const ALLOWED = {
  pump:  ['on', 'off'],
  valve: ['open', 'close'],
  mode:  ['auto', 'manual']
};

/* ---------------------------- Helpers ----------------------------- */
const num   = v => {
  if (v === null || v === undefined || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
};
const str   = v => (typeof v === 'string' && v.trim()) ? v.trim().toLowerCase() : null;
const clamp = (v, a, b) => Math.min(b, Math.max(a, v));
const newId = () => crypto.randomBytes(8).toString('hex');

function snapshot() {
  return {
    ...state,
    history: history.slice(-60),
    log: commandLog.slice(0, 15),
    serverTime: Date.now()
  };
}

function broadcast() {
  const frame = 'data: ' + JSON.stringify(snapshot()) + '\n\n';
  for (const res of clients) {
    try { res.write(frame); } catch (_) { clients.delete(res); }
  }
}

function drainCommands() {
  const out = commands.splice(0, commands.length);
  out.forEach(c => { c.status = 'sent'; });
  return out;
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '', size = 0, done = false;
    const finish = (fn, v) => { if (done) return; done = true; fn(v); };
    req.on('data', chunk => {
      size += chunk.length;
      if (size > 32 * 1024) { finish(reject, new Error('payload too large')); req.destroy(); return; }
      data += chunk;
    });
    req.on('end', () => {
      if (!data) return finish(resolve, {});
      try { finish(resolve, JSON.parse(data)); } catch (e) { finish(reject, e); }
    });
    req.on('error', e => finish(reject, e));
  });
}

function sendJson(res, status, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store'
  });
  res.end(body);
}

const authOk = req => req.headers['x-api-key'] === API_KEY;

/* ------------------------- Route handlers ------------------------- */
async function handleTelemetry(req, res) {
  if (!authOk(req)) return sendJson(res, 401, { ok: false, error: 'unauthorized' });
  let b;
  try { b = await readBody(req); }
  catch (e) { return sendJson(res, 400, { ok: false, error: 'invalid json' }); }

  const t = Date.now();
  state.deviceId = str(b.device_id) || state.deviceId || 'tank-01';
  state.fw       = str(b.fw) || state.fw;

  /* Level: 0 or 100 from the float sensor, but any 0..100 is accepted */
  const lvl = num(b.level_pct);
  if (lvl !== null) state.levelPct = clamp(lvl, 0, 100);

  /* Volume */
  const cap = num(b.capacity_l);
  if (cap !== null && cap > 0) state.capacityL = cap;
  if (state.levelPct !== null) {
    state.volumeL = Math.round((state.levelPct / 100) * state.capacityL * 10) / 10;
  }
  const vol = num(b.volume_l);
  if (vol !== null) state.volumeL = vol;

  /* Connectivity */
  const rssi = num(b.rssi);     if (rssi !== null) state.rssi    = rssi;
  const up   = num(b.uptime_s); if (up   !== null) state.uptimeS = up;

  /* Actuator feedback */
  const pump = str(b.pump);
  if (pump && ALLOWED.pump.includes(pump)) state.pump = pump;

  const valve = str(b.valve);
  if (valve === 'open')   state.valve = 'open';
  if (valve === 'close' || valve === 'closed') state.valve = 'closed';

  const mode = str(b.mode);
  if (mode && ALLOWED.mode.includes(mode)) state.mode = mode;

  /* Liveness */
  state.online    = true;
  state.lastSeen  = t;
  state.updatedAt = t;

  /* Trend */
  history.push({ t, level: state.levelPct === null ? 0 : Math.round(state.levelPct * 10) / 10 });
  if (history.length > HISTORY_MAX) history.shift();

  broadcast();

  const reply = { ok: true, server_time: t };
  if (b.pull_commands === true || b.pull_commands === 1 || req.headers['x-pull-commands'] === '1') {
    reply.commands = drainCommands();
  }
  sendJson(res, 200, reply);
}

function handleDeviceCommands(req, res) {
  if (!authOk(req)) return sendJson(res, 401, { ok: false, error: 'unauthorized' });
  sendJson(res, 200, { ok: true, server_time: Date.now(), commands: drainCommands() });
}

async function handleAck(req, res) {
  if (!authOk(req)) return sendJson(res, 401, { ok: false, error: 'unauthorized' });
  let b;
  try { b = await readBody(req); }
  catch (e) { return sendJson(res, 400, { ok: false, error: 'invalid json' }); }
  const { id, status } = b || {};
  const entry = commandLog.find(c => c.id === id);
  if (entry) {
    entry.status = status === 'failed' ? 'failed' : 'executed';
    broadcast();
  }
  sendJson(res, 200, { ok: true });
}

async function handleControl(req, res) {
  let b;
  try { b = await readBody(req); }
  catch (e) { return sendJson(res, 400, { ok: false, error: 'invalid json' }); }
  const action = String((b && b.action) || '').toLowerCase();
  const value  = String((b && b.value)  || '').toLowerCase();

  if (!ALLOWED[action] || !ALLOWED[action].includes(value)) {
    return sendJson(res, 400, { ok: false, error: 'invalid action or value' });
  }

  const cmd = { id: newId(), action, value, status: 'queued', ts: Date.now() };
  commands.push(cmd);
  commandLog.unshift({ id: cmd.id, action, value, status: 'queued', ts: cmd.ts });
  while (commandLog.length > LOG_MAX) commandLog.pop();

  if (action === 'pump')  state.pump  = value;
  if (action === 'valve') state.valve = value === 'open' ? 'open' : 'closed';
  if (action === 'mode')  state.mode  = value;

  broadcast();
  sendJson(res, 200, { ok: true, command: cmd });
}

function handleStream(req, res) {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache, no-transform',
    'Connection': 'keep-alive',
    'X-Accel-Buffering': 'no'
  });
  res.write('retry: 3000\n\n');
  clients.add(res);
  res.write('data: ' + JSON.stringify(snapshot()) + '\n\n');

  const hb = setInterval(() => { try { res.write(': ping\n\n'); } catch (_) {} }, 20000);
  const cleanup = () => { clearInterval(hb); clients.delete(res); };
  req.on('close', cleanup);
  res.on('close', cleanup);
}

/* --------------------------- Dashboard ---------------------------- */
const HTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Water Tank Monitoring System</title>
<style>
  :root{
    --bg:#0b0f17;--panel:#131b29;--panel-2:#0e1420;--line:#1e2839;--line-soft:#182233;
    --text:#e7eef9;--muted:#8b9ab3;--dim:#5d6b84;--accent:#2ad1b0;--warn:#f3a13a;--danger:#f0526a;
  }
  *{box-sizing:border-box}
  body{margin:0;background:#0b0f17;
    background-image:radial-gradient(900px 520px at 15% -15%,#17233c 0%,rgba(11,15,23,0) 70%);
    color:var(--text);font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;
    font-size:14px;line-height:1.45;-webkit-font-smoothing:antialiased}
  .wrap{max-width:1240px;margin:0 auto;padding:22px 22px 64px}
  .topbar{display:flex;align-items:flex-end;justify-content:space-between;gap:24px;flex-wrap:wrap;
    padding:6px 0 20px;border-bottom:1px solid var(--line);margin-bottom:22px}
  h1{font-size:19px;font-weight:600;margin:0;letter-spacing:-.01em}
  .brand p{margin:4px 0 0;color:var(--muted);font-size:12.5px}
  .statusbar{display:flex;gap:10px;flex-wrap:wrap}
  .stat{background:var(--panel-2);border:1px solid var(--line);border-radius:10px;padding:7px 12px;min-width:118px}
  .stat .k{display:block;font-size:10px;letter-spacing:.09em;text-transform:uppercase;color:var(--dim);margin-bottom:2px}
  .stat .v{display:block;font-size:12.5px;font-weight:600;font-variant-numeric:tabular-nums}
  .grid{display:grid;grid-template-columns:360px 1fr;gap:18px;align-items:start}
  @media (max-width:920px){.grid{grid-template-columns:1fr}}
  .col{display:grid;gap:18px}
  .card{background:linear-gradient(180deg,#131b29 0%,#0f1522 100%);border:1px solid var(--line);border-radius:14px;padding:18px}
  .card h2{margin:0 0 16px;font-size:11px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:var(--muted)}
  .gauge{width:230px;height:230px;margin:4px auto 18px;border-radius:50%;
    background:conic-gradient(var(--accent) 0%,#1a2334 0);display:grid;place-items:center;position:relative;transition:background .45s ease}
  .gauge::after{content:'';position:absolute;inset:16px;border-radius:50%;
    background:radial-gradient(180px 180px at 50% 30%,#131c2b 0%,#0d131e 100%);border:1px solid var(--line-soft)}
  .gauge-inner{position:relative;z-index:1;text-align:center}
  .pct{display:block;font-size:44px;font-weight:600;letter-spacing:-.03em;font-variant-numeric:tabular-nums}
  .pct-label{display:block;font-size:10.5px;letter-spacing:.16em;color:var(--muted);margin-top:2px}
  .meta{display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px}
  .meta > div{background:var(--panel-2);border:1px solid var(--line-soft);border-radius:10px;padding:9px 11px}
  .meta .k{display:block;font-size:10px;text-transform:uppercase;letter-spacing:.08em;color:var(--dim)}
  .meta .v{display:block;font-size:14px;font-weight:600;margin-top:3px;font-variant-numeric:tabular-nums}
  .spark{width:100%;height:56px;display:block;margin-top:16px;
    background:linear-gradient(180deg,rgba(42,209,176,.07),rgba(42,209,176,0));border:1px solid var(--line-soft);border-radius:10px}
  .row{display:flex;justify-content:space-between;align-items:center;padding:11px 0;border-bottom:1px solid var(--line-soft)}
  .row:last-child{border-bottom:none}
  .row .k{color:var(--muted);font-size:13px}
  .row .v{font-weight:600;font-size:13.5px;font-variant-numeric:tabular-nums}
  .pill{display:inline-block;padding:2px 9px;border-radius:999px;font-size:11px;font-weight:700;letter-spacing:.06em;text-transform:uppercase}
  .pill.on{background:rgba(42,209,176,.14);color:var(--accent);border:1px solid rgba(42,209,176,.35)}
  .pill.off{background:rgba(139,154,179,.1);color:var(--muted);border:1px solid var(--line)}
  .pill.warn{background:rgba(243,161,58,.13);color:var(--warn);border:1px solid rgba(243,161,58,.35)}
  .pill.err{background:rgba(240,82,106,.13);color:var(--danger);border:1px solid rgba(240,82,106,.35)}
  .controls{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px}
  .btn{appearance:none;cursor:pointer;font:inherit;font-weight:600;font-size:13px;padding:12px 14px;border-radius:10px;
    border:1px solid var(--line);background:#151d2c;color:var(--text);transition:background .15s,border-color .15s}
  .btn:hover{background:#1b2536;border-color:#2b3a52}
  .btn:active{transform:translateY(1px)}
  .btn.primary{background:rgba(42,209,176,.13);border-color:rgba(42,209,176,.4);color:var(--accent)}
  .btn.primary:hover{background:rgba(42,209,176,.2)}
  .btn.danger{background:rgba(240,82,106,.12);border-color:rgba(240,82,106,.4);color:var(--danger)}
  .btn.danger:hover{background:rgba(240,82,106,.18)}
  .btn:disabled{opacity:.45;cursor:not-allowed}
  .hint{color:var(--dim);font-size:11.5px;margin:14px 0 0}
  table{width:100%;border-collapse:collapse;font-size:12.5px}
  th{text-align:left;font-size:10px;letter-spacing:.09em;text-transform:uppercase;color:var(--dim);font-weight:600;
    padding:0 0 8px;border-bottom:1px solid var(--line)}
  td{padding:9px 0;border-bottom:1px solid var(--line-soft);color:var(--muted)}
  td.mono{font-variant-numeric:tabular-nums;color:var(--text)}
  tr:last-child td{border-bottom:none}
</style>
</head>
<body>
<div class="wrap">
  <header class="topbar">
    <div class="brand">
      <h1>Water Tank Monitoring System</h1>
      <p>ESP32 telemetry, reservoir level and pump control</p>
    </div>
    <div class="statusbar">
      <div class="stat"><span class="k">Link</span><span class="v" id="link">CONNECTING</span></div>
      <div class="stat"><span class="k">Device</span><span class="v" id="device">--</span></div>
      <div class="stat"><span class="k">Last Packet</span><span class="v" id="lastseen">--</span></div>
    </div>
  </header>

  <div class="grid">
    <section class="card">
      <h2>Reservoir Level</h2>
      <div class="gauge" id="gauge">
        <div class="gauge-inner">
          <span class="pct" id="pct">--</span>
          <span class="pct-label">PERCENT FULL</span>
        </div>
      </div>
      <div class="meta">
        <div><span class="k">Volume</span><span class="v" id="volume">--</span></div>
        <div><span class="k">Capacity</span><span class="v" id="capacity">--</span></div>
        <div><span class="k">Headroom</span><span class="v" id="headroom">--</span></div>
      </div>
      <svg class="spark" viewBox="0 0 300 56" preserveAspectRatio="none">
        <polyline id="line" fill="none" stroke="#2ad1b0" stroke-width="2"
          stroke-linejoin="round" stroke-linecap="round" points=""></polyline>
      </svg>
    </section>

    <div class="col">
      <section class="card">
        <h2>Device Status</h2>
        <div class="row"><span class="k">Wi-Fi signal</span><span class="v" id="rssi">--</span></div>
        <div class="row"><span class="k">Device uptime</span><span class="v" id="uptime">--</span></div>
        <div class="row"><span class="k">Pump</span><span class="v"><span class="pill off" id="pump">OFF</span></span></div>
        <div class="row"><span class="k">Valve</span><span class="v"><span class="pill off" id="valve">CLOSED</span></span></div>
        <div class="row"><span class="k">Control mode</span><span class="v"><span class="pill off" id="mode">AUTO</span></span></div>
      </section>

      <section class="card">
        <h2>Pump &amp; Valve Control</h2>
        <div class="controls">
          <button class="btn primary" data-action="pump"  data-value="on">Stop Pump</button>
          <button class="btn danger"  data-action="pump"  data-value="off">Start Pump</button>
          <button class="btn" data-action="mode"  data-value="auto">Automatic Mode</button>
          <button class="btn" data-action="mode"  data-value="manual">Manual Mode</button>
          <button class="btn" data-action="valve" data-value="open">Open Valve</button>
          <button class="btn" data-action="valve" data-value="close">Close Valve</button>
        </div>
        <p class="hint" id="hint">Commands are queued and delivered to the ESP32 on its next telemetry cycle (every 3 s).</p>
      </section>

      <section class="card">
        <h2>Command Log</h2>
        <table>
          <thead><tr><th>Time</th><th>Action</th><th>Value</th><th>Status</th></tr></thead>
          <tbody id="log"></tbody>
        </table>
      </section>
    </div>
  </div>
</div>

<script>
(function () {
  'use strict';
  var $ = function (id) { return document.getElementById(id); };
  var last = null;

  function fmtL(v) {
    if (v === null || v === undefined) return '--';
    return Math.round(v).toLocaleString() + ' L';
  }
  function fmtUp(s) {
    if (s === null || s === undefined) return '--';
    s = Math.round(s);
    var d = Math.floor(s / 86400); s -= d * 86400;
    var h = Math.floor(s / 3600);  s -= h * 3600;
    var m = Math.floor(s / 60);    s -= m * 60;
    if (d) return d + 'd ' + h + 'h ' + m + 'm';
    if (h) return h + 'h ' + m + 'm';
    return m + 'm ' + s + 's';
  }
  function time(ts) { return new Date(ts).toLocaleTimeString(); }
  function esc(s) {
    return String(s).replace(/[&<>"']/g, function (c) {
      return { '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c];
    });
  }
  function levelColor(p) {
    if (p === null || p === undefined) return '#2b3a52';
    if (p < 20) return '#f0526a';
    if (p < 40) return '#f3a13a';
    return '#2ad1b0';
  }
  function pill(id, text, cls) {
    var e = $(id);
    e.textContent = text;
    e.className = 'pill ' + cls;
  }
  function statusPill(status) {
    var cls = status === 'executed' ? 'on' : status === 'failed' ? 'err' : 'warn';
    return '<span class="pill ' + cls + '">' + esc(status) + '</span>';
  }
  function setLink(ok) {
    var e = $('link');
    e.textContent = ok ? 'LIVE' : 'OFFLINE';
    e.style.color = ok ? 'var(--accent)' : 'var(--danger)';
  }

  function render(s) {
    last = s;
    setLink(!!s.online);
    $('device').textContent = s.deviceId || '--';

    var pct = (s.levelPct === null || s.levelPct === undefined) ? null : Number(s.levelPct);
    $('pct').textContent = (pct === null) ? '--' : Math.round(pct) + '%';
    $('gauge').style.background =
      'conic-gradient(' + levelColor(pct) + ' ' + (pct === null ? 0 : pct) + '%, #1a2334 0)';

    $('volume').textContent   = fmtL(s.volumeL);
    $('capacity').textContent = fmtL(s.capacityL);
    $('headroom').textContent =
      (s.volumeL !== null && s.volumeL !== undefined && s.capacityL)
        ? fmtL(Math.max(0, s.capacityL - s.volumeL)) : '--';

    $('rssi').textContent =
      (s.rssi === null || s.rssi === undefined) ? '--' : Math.round(s.rssi) + ' dBm';
    $('uptime').textContent = fmtUp(s.uptimeS);

    pill('pump',  s.pump === 'on' ? 'ON' : 'OFF',        s.pump === 'on' ? 'on' : 'off');
    pill('valve', s.valve === 'open' ? 'OPEN' : 'CLOSED', s.valve === 'open' ? 'on' : 'off');
    pill('mode',  s.mode === 'auto' ? 'AUTO' : 'MANUAL', s.mode === 'auto' ? 'on' : 'warn');

    drawSpark(s.history);
    renderLog(s.log);
    updateLastSeen();
  }

  function drawSpark(hist) {
    var line = $('line');
    if (!hist || hist.length < 2) { line.setAttribute('points', ''); return; }
    var w = 300, h = 56, pts = [];
    for (var i = 0; i < hist.length; i++) {
      var x = (i / (hist.length - 1)) * w;
      var lv = Math.max(0, Math.min(100, hist[i].level));
      var y = h - (lv / 100) * h;
      pts.push(x.toFixed(1) + ',' + y.toFixed(1));
    }
    line.setAttribute('points', pts.join(' '));
  }

  function renderLog(entries) {
    var tb = $('log');
    tb.innerHTML = '';
    if (!entries || !entries.length) {
      tb.innerHTML = '<tr><td colspan="4" style="color:#5d6b84">No commands issued yet.</td></tr>';
      return;
    }
    for (var i = 0; i < entries.length; i++) {
      var e = entries[i];
      var tr = document.createElement('tr');
      tr.innerHTML =
        '<td class="mono">' + esc(time(e.ts)) + '</td>' +
        '<td>' + esc(e.action) + '</td>' +
        '<td class="mono">' + esc(e.value) + '</td>' +
        '<td>' + statusPill(e.status) + '</td>';
      tb.appendChild(tr);
    }
  }

  function updateLastSeen() {
    if (!last || !last.lastSeen) { $('lastseen').textContent = '--'; return; }
    var d = Math.round((Date.now() - last.lastSeen) / 1000);
    $('lastseen').textContent = d < 2 ? 'just now' : d + 's ago';
  }
  setInterval(updateLastSeen, 1000);

  function flash(msg) {
    var h = $('hint');
    var original = 'Commands are queued and delivered to the ESP32 on its next telemetry cycle (every 3 s).';
    h.textContent = msg;
    h.style.color = 'var(--danger)';
    setTimeout(function () { h.textContent = original; h.style.color = ''; }, 3000);
  }

  function send(action, value, btn) {
    btn.disabled = true;
    fetch('/api/control', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ action: action, value: value })
    })
      .then(function (r) { return r.json(); })
      .then(function (res) {
        btn.disabled = false;
        if (!res.ok) flash('Command rejected: ' + (res.error || 'unknown error'));
      })
      .catch(function () {
        btn.disabled = false;
        flash('Network error — command not sent.');
      });
  }

  var buttons = document.querySelectorAll('.btn[data-action]');
  for (var i = 0; i < buttons.length; i++) {
    (function (btn) {
      btn.addEventListener('click', function () {
        send(btn.getAttribute('data-action'), btn.getAttribute('data-value'), btn);
      });
    })(buttons[i]);
  }

  function boot() {
    fetch('/api/state')
      .then(function (r) { return r.json(); })
      .then(render)
      .catch(function () { setLink(false); });

    var es = new EventSource('/api/stream');
    es.onopen    = function () { setLink(true); };
    es.onmessage = function (ev) {
      try { render(JSON.parse(ev.data)); } catch (e) {}
    };
    es.onerror   = function () { setLink(false); };
  }
  boot();
})();
</script>
</body>
</html>`;

/* ---------------------------- Router ------------------------------ */
const server = http.createServer(async (req, res) => {
  const url    = new URL(req.url, 'http://' + (req.headers.host || 'localhost'));
  const path   = url.pathname;
  const method = req.method;

  try {
    if (method === 'GET' && (path === '/' || path === '/index.html')) {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      return res.end(HTML);
    }
    if (method === 'GET'  && path === '/api/state')           return sendJson(res, 200, snapshot());
    if (method === 'GET'  && path === '/api/health')          return sendJson(res, 200, { ok: true, online: state.online, uptime: process.uptime() });
    if (method === 'GET'  && path === '/api/stream')          return handleStream(req, res);
    if (method === 'POST' && path === '/api/telemetry')       { await handleTelemetry(req, res); return; }
    if (method === 'GET'  && path === '/api/device/commands') return handleDeviceCommands(req, res);
    if (method === 'POST' && path === '/api/device/ack')      { await handleAck(req, res); return; }
    if (method === 'POST' && path === '/api/control')         { await handleControl(req, res); return; }
    if (path.indexOf('/api/') === 0) return sendJson(res, 404, { ok: false, error: 'not found' });

    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('Not found');
  } catch (e) {
    console.error('Request error:', e);
    if (!res.headersSent) sendJson(res, 500, { ok: false, error: 'server error' });
  }
});

/* --------------------- Offline watchdog --------------------------- */
setInterval(() => {
  if (state.online && state.lastSeen && Date.now() - state.lastSeen > OFFLINE_MS) {
    state.online = false;
    broadcast();
  }
}, 2000);

/* ------------------- Render keep-alive ping ----------------------- */
if (SELF_URL) {
  const ping = () => {
    const mod = SELF_URL.startsWith('https') ? https : http;
    mod.get(SELF_URL + '/api/health', resp => {
      resp.resume();
      console.log('[keep-alive] ' + resp.statusCode + ' ' + new Date().toISOString());
    }).on('error', err => {
      console.error('[keep-alive] failed:', err.message);
    });
  };
  setTimeout(ping, 30 * 1000);
  setInterval(ping, 10 * 60 * 1000);
  console.log('Keep-alive enabled for ' + SELF_URL);
} else {
  console.log('Keep-alive disabled (RENDER_EXTERNAL_URL not set) — normal for local dev');
}

/* --------------------------- Listen ------------------------------- */
server.listen(PORT, HOST, () => {
  console.log('Water Tank Monitoring System');
  console.log('  Listening on ' + HOST + ':' + PORT);
  console.log('  Dashboard  : http://localhost:' + PORT);
  console.log('  API key    : ' + (API_KEY === 'dev-key-change-me'
    ? 'DEV KEY — set API_KEY in Render Environment Variables'
    : 'configured (' + API_KEY.slice(0, 4) + '...' + API_KEY.slice(-4) + ')'));
  console.log('  Capacity   : ' + CAPACITY_L + ' L');
});
