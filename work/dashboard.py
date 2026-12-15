"""Dashboard météo global (Kafka / Spark / HDFS).

Lancement dans un terminal JupyterLab :
    python dashboard.py
Puis ouvrir http://localhost:8000 dans le navigateur.

Endpoints :
    GET /                    page HTML unique (Chart.js via CDN)
    GET /api/overview        pays/villes disponibles dans HDFS
    GET /api/city            données d'une ville (?country=&city=)
                             : history, seasonal_profile, records, anomalies
    GET /api/alerts          agrégation des alertes + code météo dominant par pays
    GET /api/live            derniers messages temps réel (Kafka)
"""
import json
import time
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlparse

import requests
from kafka import KafkaConsumer, TopicPartition

WEBHDFS_URL = "http://namenode:9870/webhdfs/v1"
HDFS_USER = "root"
HDFS_BASE = "/hdfs-data"
BOOTSTRAP_SERVERS = "kafka:9092"
TOPIC_TRANSFORMED = "weather_transformed"
TOPIC_ANOMALIES = "weather_anomalies"
PORT = 8000


# ----------------------------- Accès HDFS (WebHDFS) -----------------------------

def _url(path):
    clean = "/" + path.strip("/")
    return WEBHDFS_URL + "/".join(quote(p, safe="") for p in clean.split("/"))


def _list_dir(path):
    r = requests.get(_url(path), params={"op": "LISTSTATUS", "user.name": HDFS_USER}, timeout=10)
    if r.status_code == 404:
        return []
    r.raise_for_status()
    return [f["pathSuffix"] for f in r.json()["FileStatuses"]["FileStatus"]]


def _read_text(path):
    r = requests.get(_url(path), params={"op": "OPEN", "user.name": HDFS_USER}, timeout=60)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.text


def _read_json(path):
    text = _read_text(path)
    if text is None:
        return None
    return json.loads(text)


def _read_json_lines(path, limit=None):
    text = _read_text(path)
    if text is None:
        return []
    lines = [l for l in text.splitlines() if l.strip()]
    if limit:
        lines = lines[-limit:]
    out = []
    for line in lines:
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            pass
    return out


# ----------------------------- Données métier -----------------------------

def overview():
    countries = []
    for country in _list_dir(HDFS_BASE):
        cities = sorted(_list_dir(f"{HDFS_BASE}/{country}"))
        countries.append({"country": country, "cities": cities})
    return {"countries": countries}


def city_data(country, city):
    base = f"{HDFS_BASE}/{country}/{city}"
    history = _read_json_lines(f"{base}/weather_history_raw/data.json")

    profile = []
    profile_dirs = sorted(_list_dir(f"{base}/seasonal_profile_enriched"))
    if profile_dirs:
        profile = _read_json_lines(f"{base}/seasonal_profile_enriched/{profile_dirs[-1]}/profile.json")

    records_doc = _read_json(f"{base}/weather_records/records.json") or {}

    anomalies = []
    for year in _list_dir(f"{base}/anomalies"):
        for month in _list_dir(f"{base}/anomalies/{year}"):
            anomalies.extend(_read_json_lines(f"{base}/anomalies/{year}/{month}/anomalies.json"))
    anomalies.sort(key=lambda a: a.get("event_time") or "")

    return {
        "country": country,
        "city": city,
        "history_count": len(history),
        "history": history,
        "seasonal_profile": profile,
        "records": records_doc.get("records", []),
        "anomalies": anomalies[-200:],
    }


def alerts_summary():
    cities = []
    country_codes = defaultdict(lambda: defaultdict(int))
    for entry in overview()["countries"]:
        for city in entry["cities"]:
            rows = _read_json_lines(f"{HDFS_BASE}/{entry['country']}/{city}/alerts.json", limit=2000)
            wind_counts = defaultdict(int)
            heat_counts = defaultdict(int)
            for row in rows:
                wind_counts[row.get("wind_alert_level") or "unknown"] += 1
                heat_counts[row.get("heat_alert_level") or "unknown"] += 1
                code = row.get("weathercode", row.get("weather_code"))
                if code is not None:
                    country_codes[entry["country"]][str(code)] += 1
            cities.append({
                "country": entry["country"],
                "city": city,
                "total": len(rows),
                "wind": dict(wind_counts),
                "heat": dict(heat_counts),
            })
    top_code = {
        country: (max(counts.items(), key=lambda kv: kv[1])[0] if counts else None)
        for country, counts in country_codes.items()
    }
    return {"cities": cities, "top_weather_code": top_code}


def tail_topic(topic, n, max_wait=2.0):
    """Lit les n derniers messages d'un topic sans consommer le groupe."""
    try:
        consumer = KafkaConsumer(bootstrap_servers=BOOTSTRAP_SERVERS)
    except Exception:
        return []
    out = []
    try:
        parts = [TopicPartition(topic, p) for p in (consumer.partitions_for_topic(topic) or [])]
        if not parts:
            return []
        consumer.assign(parts)
        end = consumer.end_offsets(parts)
        for tp in parts:
            consumer.seek(tp, max(0, end[tp] - n))
        deadline = time.time() + max_wait
        while time.time() < deadline:
            batch = consumer.poll(timeout_ms=500, max_records=n)
            for records in batch.values():
                for record in records:
                    try:
                        out.append(json.loads(record.value.decode("utf-8")))
                    except Exception:
                        pass
            if len(out) >= n:
                break
        return out[-n:]
    finally:
        consumer.close()


def live_data():
    return {
        "measurements": tail_topic(TOPIC_TRANSFORMED, 60),
        "anomalies": tail_topic(TOPIC_ANOMALIES, 30),
    }


# ----------------------------- Page HTML -----------------------------

HTML_PAGE = r"""<!doctype html>
<html lang="fr">
<head>
<meta charset="utf-8">
<title>Dashboard Meteo - Kafka / Spark / HDFS</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
<style>
 body { font-family: system-ui, sans-serif; margin: 0; background: #f4f6f8; color: #223; }
 header { background: #1d3557; color: #fff; padding: 14px 24px; }
 header h1 { margin: 0; font-size: 20px; }
 nav { display: flex; gap: 8px; padding: 10px 24px; background: #fff; border-bottom: 1px solid #dde; flex-wrap: wrap; align-items: center; }
 nav button { border: 1px solid #ccd; background: #fff; padding: 8px 14px; border-radius: 8px; cursor: pointer; }
 nav button.active { background: #1d3557; color: #fff; border-color: #1d3557; }
 nav select { padding: 6px 10px; border-radius: 8px; border: 1px solid #ccd; }
 section { display: none; padding: 18px 24px; }
 section.visible { display: block; }
 .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); gap: 16px; }
 .card { background: #fff; border-radius: 12px; padding: 14px; box-shadow: 0 1px 4px rgba(0,0,0,.08); }
 .card h3 { margin: 0 0 10px; font-size: 15px; }
 .kpis { display: flex; gap: 16px; flex-wrap: wrap; margin-bottom: 16px; }
 .kpi { background: #fff; border-radius: 12px; padding: 12px 18px; box-shadow: 0 1px 4px rgba(0,0,0,.08); font-size: 13px; }
 .kpi b { font-size: 22px; display: block; }
 table { border-collapse: collapse; width: 100%; font-size: 13px; }
 th, td { text-align: left; padding: 5px 8px; border-bottom: 1px solid #eee; }
 .feed { max-height: 260px; overflow: auto; }
 canvas { max-height: 260px; }
</style>
</head>
<body>
<header><h1>Dashboard Meteo - Kafka / Spark / HDFS</h1></header>
<nav>
 <button data-tab="realtime" class="active">Temps reel</button>
 <button data-tab="history">Historique &amp; records</button>
 <button data-tab="seasonal">Profil saisonnier</button>
 <button data-tab="alerts">Alertes &amp; anomalies</button>
 <span style="margin-left:auto">Pays <select id="country"></select>
 Ville <select id="city"></select></span>
</nav>

<section id="tab-realtime" class="visible">
 <div class="kpis" id="kpis"></div>
 <div class="grid">
  <div class="card"><h3>Temperature (temps reel)</h3><canvas id="rtTemp"></canvas></div>
  <div class="card"><h3>Vitesse du vent (temps reel)</h3><canvas id="rtWind"></canvas></div>
 </div>
</section>

<section id="tab-history">
 <div class="kpis" id="records"></div>
 <div class="grid">
  <div class="card"><h3>Temperatures historiques (10 ans)</h3><canvas id="hTemp"></canvas></div>
  <div class="card"><h3>Rafales de vent (10 ans)</h3><canvas id="hWind"></canvas></div>
 </div>
</section>

<section id="tab-seasonal">
 <div class="grid">
  <div class="card"><h3>Temperature moyenne par mois</h3><canvas id="sTemp"></canvas></div>
  <div class="card"><h3>Vent moyen &amp; probabilite d'alerte</h3><canvas id="sWind"></canvas></div>
 </div>
</section>

<section id="tab-alerts">
 <div class="grid">
  <div class="card"><h3>Alertes par niveau (toutes villes)</h3><canvas id="aLevels"></canvas></div>
  <div class="card"><h3>Flux d'anomalies temps reel</h3><div class="feed"><table id="anomaliesTable"></table></div></div>
  <div class="card"><h3>Code meteo le plus frequent par pays</h3><table id="weatherCodes"></table></div>
 </div>
</section>

<script>
const MONTHS = ["janv","fevr","mars","avr","mai","juin","juil","aout","sept","oct","nov","dec"];
const charts = {};
function makeChart(id, cfg) { if (charts[id]) charts[id].destroy(); charts[id] = new Chart(document.getElementById(id), cfg); }
async function fetchJSON(url) {
  const r = await fetch(url);
  if (!r.ok) { let msg = r.statusText; try { msg = (await r.json()).error || msg; } catch (e) {} throw new Error(msg); }
  return r.json();
}

document.querySelectorAll("nav button[data-tab]").forEach(btn => {
  btn.addEventListener("click", () => {
    document.querySelectorAll("nav button[data-tab]").forEach(b => b.classList.remove("active"));
    document.querySelectorAll("section").forEach(s => s.classList.remove("visible"));
    btn.classList.add("active");
    document.getElementById("tab-" + btn.dataset.tab).classList.add("visible");
  });
});

let OVERVIEW = null;

async function loadOverview() {
  OVERVIEW = await fetchJSON("/api/overview");
  const selC = document.getElementById("country");
  selC.innerHTML = "";
  if (!OVERVIEW.countries.length) {
    document.getElementById("kpis").innerHTML =
      "<div class='kpi'>Aucune donnee HDFS : lancez les producteurs et les consommateurs.</div>";
    return;
  }
  OVERVIEW.countries.forEach(c => {
    const o = document.createElement("option"); o.value = c.country; o.textContent = c.country; selC.appendChild(o);
  });
  selC.onchange = loadCities;
  loadCities();
}

function loadCities() {
  const c = OVERVIEW.countries.find(x => x.country === document.getElementById("country").value);
  const selCity = document.getElementById("city");
  selCity.innerHTML = "";
  (c ? c.cities : []).forEach(city => {
    const o = document.createElement("option"); o.value = city; o.textContent = city; selCity.appendChild(o);
  });
  selCity.onchange = loadCityData;
  loadCityData();
}

async function loadCityData() {
  const country = document.getElementById("country").value;
  const city = document.getElementById("city").value;
  if (!country || !city) return;
  const data = await fetchJSON("/api/city?country=" + encodeURIComponent(country) + "&city=" + encodeURIComponent(city));
  renderHistory(data); renderSeasonal(data); renderRecords(data);
}

function renderHistory(data) {
  const h = data.history.slice().sort((a, b) => (a.date < b.date ? -1 : 1));
  if (!h.length) return;
  const labels = h.map(r => r.date);
  makeChart("hTemp", { type: "line", data: { labels, datasets: [
    { label: "T max (C)", data: h.map(r => r.temperature_max), pointRadius: 0, borderWidth: 1, borderColor: "#e2703a" },
    { label: "T moyenne (C)", data: h.map(r => r.temperature_mean), pointRadius: 0, borderWidth: 1, borderColor: "#1d3557" },
    { label: "T min (C)", data: h.map(r => r.temperature_min), pointRadius: 0, borderWidth: 1, borderColor: "#457b9d" } ] },
    options: { plugins: { title: { display: true, text: data.city + " (" + data.history_count + " jours)" } } } });
  makeChart("hWind", { type: "line", data: { labels, datasets: [
    { label: "Rafale max (m/s)", data: h.map(r => (r.wind_gust_max_kmh / 3.6).toFixed(2)), pointRadius: 0, borderWidth: 1, borderColor: "#2a9d8f" } ] } });
}

function renderSeasonal(data) {
  const p = data.seasonal_profile.slice().sort((a, b) => a.month - b.month);
  if (!p.length) return;
  const labels = p.map(r => MONTHS[r.month - 1]);
  makeChart("sTemp", { type: "bar", data: { labels, datasets: [
    { label: "Temperature moyenne (C)", data: p.map(r => r.temp_mean), backgroundColor: "#e76f51" } ] } });
  makeChart("sWind", { type: "bar", data: { labels, datasets: [
    { label: "Vent moyen (m/s)", data: p.map(r => r.wind_mean), backgroundColor: "#2a9d8f" },
    { label: "Prob. alerte chaleur", data: p.map(r => r.heat_alert_prob), type: "line", borderColor: "#e2703a", borderWidth: 2, tension: .3 },
    { label: "Prob. alerte vent", data: p.map(r => r.wind_alert_prob), type: "line", borderColor: "#1d3557", borderWidth: 2, tension: .3 } ] } });
}

function renderRecords(data) {
  const icons = { hottest_day: "Jour le plus chaud", coldest_day: "Jour le plus froid",
                  strongest_gust: "Rafale la plus forte", rainiest_day: "Jour le plus pluvieux",
                  rainiest_month: "Mois le plus pluvieux" };
  document.getElementById("records").innerHTML = data.records.length
    ? data.records.map(r => "<div class='kpi'><div>" + (icons[r.record_type] || r.record_type) + "</div><b>" + r.value + " " + r.unit + "</b><div>" + r.period + "</div></div>").join("")
    : "<div class='kpi'>Pas encore de records (Exercice 10).</div>";
}

function citySeries(rows, field) {
  const byCity = {};
  rows.forEach(r => { (byCity[r.city] = byCity[r.city] || []).push(r[field]); });
  return Object.entries(byCity).map(([city, values], i) => ({ label: city, data: values, borderWidth: 2, tension: .3, pointRadius: 2 }));
}

function renderAnomalies(list) {
  document.getElementById("anomaliesTable").innerHTML =
    "<tr><th>heure</th><th>ville</th><th>variable</th><th>observe</th><th>attendu</th><th>type</th></tr>" +
    (list || []).slice().reverse().map(a =>
      "<tr><td>" + (a.event_time || "").slice(11, 19) + "</td><td>" + a.city + "</td><td>" + a.variable +
      "</td><td>" + a.observed_value + "</td><td>" + a.expected_value + "</td><td>" + a.anomaly_type + "</td></tr>").join("");
}

async function loadLive() {
  try {
    const live = await fetchJSON("/api/live");
    const m = live.measurements.filter(x => x.event_time).sort((a, b) => (a.event_time < b.event_time ? -1 : 1));
    if (m.length) {
      const labels = m.map(x => x.event_time.slice(11, 19));
      makeChart("rtTemp", { type: "line", data: { labels, datasets: citySeries(m, "temperature") }, options: { animation: false } });
      makeChart("rtWind", { type: "line", data: { labels, datasets: citySeries(m, "windspeed") }, options: { animation: false } });
      const last = m[m.length - 1];
      document.getElementById("kpis").innerHTML =
        "<div class='kpi'>Derniere mesure<b>" + (last.temperature ?? "?") + " C</b><div>" + last.city + " @ " + last.event_time.slice(11, 19) + "</div></div>" +
        "<div class='kpi'>Vent<b>" + (last.windspeed ?? "?") + " m/s</b><div>" + (last.wind_alert_level || "") + "</div></div>" +
        "<div class='kpi'>Chaleur<b>" + (last.heat_alert_level || "") + "</b><div>code meteo " + (last.weathercode ?? "-") + "</div></div>" +
        "<div class='kpi'>Anomalies recentes<b>" + live.anomalies.length + "</b></div>";
    }
    renderAnomalies(live.anomalies);
  } catch (e) { /* retry au prochain cycle */ }
}

async function loadAlerts() {
  try {
    const data = await fetchJSON("/api/alerts");
    const cities = data.cities;
    makeChart("aLevels", { type: "bar", data: { labels: cities.map(c => c.city), datasets: [
      { label: "Vent level_1", data: cities.map(c => c.wind.level_1 || 0), backgroundColor: "#8ab6d6", stack: "wind" },
      { label: "Vent level_2", data: cities.map(c => c.wind.level_2 || 0), backgroundColor: "#1d3557", stack: "wind" },
      { label: "Chaleur level_1", data: cities.map(c => c.heat.level_1 || 0), backgroundColor: "#f4a261", stack: "heat" },
      { label: "Chaleur level_2", data: cities.map(c => c.heat.level_2 || 0), backgroundColor: "#e2703a", stack: "heat" } ] },
      options: { scales: { x: { stacked: true }, y: { stacked: true } } } });
    const codes = data.top_weather_code || {};
    document.getElementById("weatherCodes").innerHTML =
      "<tr><th>Pays</th><th>Code meteo dominant</th></tr>" +
      Object.entries(codes).map(([c, code]) => "<tr><td>" + c + "</td><td>" + code + "</td></tr>").join("");
  } catch (e) { /* silencieux */ }
}

loadOverview().then(loadAlerts);
loadLive();
setInterval(loadLive, 5000);
setInterval(loadAlerts, 30000);
</script>
</body>
</html>
"""


# ----------------------------- Serveur HTTP -----------------------------

class DashboardHandler(BaseHTTPRequestHandler):
    def _send_json(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html):
        body = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        params = {k: v[0] for k, v in parse_qs(parsed.query).items()}
        try:
            if parsed.path == "/":
                self._send_html(HTML_PAGE)
            elif parsed.path == "/api/overview":
                self._send_json(overview())
            elif parsed.path == "/api/city":
                self._send_json(city_data(params.get("country", ""), params.get("city", "")))
            elif parsed.path == "/api/alerts":
                self._send_json(alerts_summary())
            elif parsed.path == "/api/live":
                self._send_json(live_data())
            else:
                self._send_json({"error": "not found"}, status=404)
        except Exception as exc:  # noqa: BLE001
            self._send_json({"error": str(exc)}, status=500)

    def log_message(self, fmt, *args):
        print(f"[dashboard] {fmt % args}", flush=True)


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", PORT), DashboardHandler)
    print(f"Dashboard demarre : http://localhost:{PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nArret du dashboard.")

