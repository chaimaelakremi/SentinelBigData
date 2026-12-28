"""API de service de Sentinel Lake : fusion batch/speed, alertes, risques, santé, et direct par WebSocket."""
from __future__ import annotations

import asyncio
import datetime as dt
import logging
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Gauge, generate_latest

from . import fusion
from .store import SERVICES, STREAM_JOBS, Store

UTC = dt.timezone.utc
RULES = {
    "force_brute": "Force brute", "credential_stuffing": "Credential stuffing", "scan_ports": "Scan de ports",
    "balayage_web": "Balayage web", "exfiltration": "Exfiltration", "ecart_normale": "Écart à la normale",
    "attaque_lente": "Attaque lente",
}
log = logging.getLogger("sentinel.api")
app = FastAPI(title="Sentinel Lake", version="1.0")
store = Store()
WEB = Path(__file__).parent.parent / "dashboard"


@app.exception_handler(Exception)
async def on_error(_, exc: Exception):
    log.exception("erreur api")
    return JSONResponse({"detail": "Base de service indisponible", "type": type(exc).__name__}, status_code=503)


def now() -> dt.datetime:
    return dt.datetime.now(UTC)


def pick(service: str) -> list[str]:
    if service == "tous":
        return SERVICES
    if service not in SERVICES:
        raise HTTPException(404, "service inconnu")
    return [service]


def explain(a: dict) -> str:
    """Phrase lisible par un analyste : ce qui a été vu, ce qui était attendu, la règle qui a déclenché."""
    o, t = a["observed"] or 0, a["threshold"] or 0
    fr = lambda v: f"{v:,.0f}".replace(",", "\u202f")  # noqa: E731
    base = "" if a["expected"] is None else f" Normale pour ce créneau : {fr(a['expected'])}, écart de {a['deviation']:.0f} σ."
    return {
        "force_brute": f"{fr(o)} échecs de connexion en une minute sur le compte {a['target']} (seuil {fr(t)}).",
        "credential_stuffing": f"{fr(o)} comptes différents en échec en une minute depuis {a['source']} (seuil {fr(t)} comptes).",
        "scan_ports": f"{fr(o)} ports refusés en une minute sur {a['target']} (seuil {fr(t)}).",
        "balayage_web": (f"{fr(o)} motifs d'injection en une minute sur {a['target']} (seuil {fr(t)})." if t < 10 else
                         f"{fr(o)} réponses 4xx en une minute sur {a['target']} (seuil {fr(t)})."),
        "exfiltration": f"{o / 1e6:,.0f} Mo sortis en une minute depuis {a['target']} (seuil {t / 1e6:.0f} Mo).",
        "ecart_normale": f"{fr(o)} événements en une minute sur {a['target']}, dont {100 * (a['error_rate'] or 0):.0f} % en erreur.",
    }.get(a["rule"], "") + base


def traffic(service: str, start: dt.datetime, end: dt.datetime, grain: str) -> dict:
    services, state = pick(service), store.state()
    cu = state["covered_until"] if state else None
    p = fusion.plan(start, end, cu, grain)
    batch = [r for span in p.batch for r in store.minutes("batch", services, span)]
    points = fusion.merge(p, store.hours(services, p.hourly), batch, store.minutes("speed", services, p.speed), grain)
    return {"covered_until": cu, "grain": grain, "service": service, "points": points}


def live_snapshot(service: str = "tous", minutes: int = 60) -> dict:
    t, services = now(), pick(service)
    end = fusion.floor_minute(t) + fusion.MINUTE
    data = traffic(service, end - dt.timedelta(minutes=minutes), end, "minute")
    base = store.baseline()
    known = {p["t"]: p for p in data["points"]}
    curve = []
    for i in range(minutes):
        m = end - dt.timedelta(minutes=minutes - i)
        band, p = fusion.baseline_band(base, services, m), known.get(m)
        curve.append({"t": m, "events": p["events"] if p else None, "errors": p["errors"] if p else None,
                      "origin": p["origin"] if p else None, "expected": round(band[0], 1) if band else None,
                      "low": round(max(0, band[0] - 3 * band[1]), 1) if band else None,
                      "high": round(band[0] + 3 * band[1], 1) if band else None})
    inc = fusion.incidents(store.alerts(t - dt.timedelta(minutes=60), t), t)
    for i in inc:
        i["explication"], i["libelle"] = explain(i), RULES.get(i["rule"], i["rule"])
    det = store.health("detection", 30)
    lat = [h["latency_p95"] for h in det if h["latency_p95"]]
    last_min = [c for c in curve[:-1] if c["events"] is not None]
    recent = [h for h in det if (t - h["ts"]).total_seconds() < 40]
    per_service = []
    prev = end - 2 * fusion.MINUTE
    view = "batch" if data["covered_until"] and prev < data["covered_until"] else "speed"
    rows = {r["service"]: r for r in store.minutes(view, SERVICES, (prev, prev + fusion.MINUTE))}
    for s in SERVICES:
        band, r = fusion.baseline_band(base, [s], prev), rows.get(s, {})
        ev = r.get("events", 0)
        per_service.append({"service": s, "events": ev, "expected": band[0] if band else None,
                            "deviation": round((ev - band[0]) / band[1], 1) if band and band[1] else None,
                            "error_rate": (r.get("errors", 0) / ev) if ev else 0})
    span = (recent[0]["ts"] - recent[-1]["ts"]).total_seconds() if len(recent) > 1 else 0
    eps = sum(h["input_rows"] for h in recent[:-1]) / span if span else 0.0
    return {"now": t, "covered_until": data["covered_until"], "events_per_second": round(eps, 1),
            "events_last_minute": last_min[-1]["events"] if last_min else 0,
            "expected_last_minute": last_min[-1]["expected"] if last_min else None,
            "latency_p95_ms": round(sorted(lat)[len(lat) // 2]) if lat else None,
            "stream_age_s": round((t - det[0]["ts"]).total_seconds()) if det else None,
            "open_incidents": sum(i["open"] for i in inc), "incidents": inc[:25], "curve": curve, "services": per_service}


@app.get("/api/health")
def health():
    store.connect().execute("SELECT now() FROM system.local")
    return {"status": "ok"}


@app.get("/api/live")
def live(service: str = "tous"):
    return live_snapshot(service)


@app.get("/api/traffic")
def get_traffic(service: str = "tous", start: dt.datetime | None = None, end: dt.datetime | None = None,
                grain: str = Query("hour", pattern="^(minute|hour)$")):
    end = end or fusion.floor_minute(now()) + fusion.MINUTE
    start = start or fusion.floor_hour(end - dt.timedelta(days=7))
    start, end = (x if x.tzinfo else x.replace(tzinfo=UTC) for x in (start, end))
    if start >= end or (grain == "minute" and end - start > dt.timedelta(days=3)):
        raise HTTPException(422, "période invalide (3 jours au plus à la minute)")
    return traffic(service, start, end, grain)


@app.get("/api/alerts")
def alerts(hours: int = Query(24, ge=1, le=336), rule: str = "", severity: str = "", text: str = ""):
    t = now()
    inc = fusion.incidents(store.alerts(t - dt.timedelta(hours=hours), t), t)
    for i in inc:
        i["explication"], i["libelle"], i["origin"] = explain(i), RULES.get(i["rule"], i["rule"]), "speed"
    q = text.lower()
    return [i for i in inc if (not rule or i["rule"] == rule) and (not severity or i["severity"] == severity)
            and (not q or q in f"{i['source']} {i['target']} {i['key']}".lower())]


@app.get("/api/attacks")
def attacks(days: int = Query(60, ge=1, le=400)):
    rows = store.attacks(now() - dt.timedelta(days=days), now())
    for r in rows:
        r["libelle"] = RULES.get(r["rule"], r["rule"])
    return sorted(rows, key=lambda r: r["started_at"], reverse=True)


@app.get("/api/risk")
def risk(kind: str = Query("source", pattern="^(source|compte|actif)$"), period: str = Query("30j", pattern="^(7j|30j|tout)$")):
    return store.ranking(kind, period)


@app.get("/api/heatmap")
def heatmap(service: str = "tous", metric: str = Query("events", pattern="^(events|errors|auth_failures|bytes_out)$")):
    base, services = store.baseline(), pick(service)
    return [{"dow": d, "hour": h, "value": round(sum(base.get((s, d, h, metric), (0, 0))[0] for s in services), 1)}
            for d in range(1, 8) for h in range(24)]


@app.get("/api/platform")
def platform():
    t, state = now(), store.state()
    jobs = []
    for j in STREAM_JOBS:
        h = store.health(j)
        jobs.append({"job": j, "age_s": round((t - h[0]["ts"]).total_seconds()) if h else None,
                     **({k: h[0][k] for k in ("lag", "batch_ms", "input_rows", "latency_p95", "ts")} if h else {})})
    return {"now": t, "state": state, "jobs": jobs, "quality": store.quality(),
            "lag_history": [{"t": h["ts"], "lag": h["lag"], "batch_ms": h["batch_ms"]} for h in reversed(store.health("detection", 120))]}


@app.get("/metrics")
def metrics():
    """Métriques métier pour Prometheus."""
    reg, t = CollectorRegistry(), now()
    s = live_snapshot(minutes=5)
    for name, doc, v in (
        ("sentinel_events_last_minute", "Événements de la dernière minute complète", s["events_last_minute"]),
        ("sentinel_events_expected", "Normale attendue pour cette minute", s["expected_last_minute"]),
        ("sentinel_open_incidents", "Incidents ouverts", s["open_incidents"]),
        ("sentinel_latency_p95_ms", "Délai p95 entre émission et écriture", s["latency_p95_ms"])):
        Gauge(name, doc, registry=reg).set(v or 0)
    g = Gauge("sentinel_batch_lag_seconds", "Distance entre maintenant et covered_until", registry=reg)
    st = store.state()
    g.set((t - st["covered_until"]).total_seconds() if st else 0)
    lag = Gauge("sentinel_stream_lag", "Messages en attente", ["job"], registry=reg)
    dur = Gauge("sentinel_stream_batch_ms", "Durée du dernier micro-lot", ["job"], registry=reg)
    for j in STREAM_JOBS:
        h = store.health(j)
        if h:
            lag.labels(j).set(h[0]["lag"] or 0)
            dur.labels(j).set(h[0]["batch_ms"] or 0)
    q = Gauge("sentinel_quality_passed", "Contrôle qualité réussi (1) ou en échec (0)", ["layer", "rule"], registry=reg)
    for r in store.quality():
        q.labels(r["layer"], r["rule"]).set(1 if r["passed"] else 0)
    return Response(generate_latest(reg), media_type=CONTENT_TYPE_LATEST)


@app.websocket("/ws/live")
async def ws(sock: WebSocket):
    await sock.accept()
    service = sock.query_params.get("service", "tous")
    try:
        while True:
            try:
                data = await asyncio.to_thread(live_snapshot, service)
                await sock.send_json({"ok": True, "data": jsonable_encoder(data)})
            except (WebSocketDisconnect, RuntimeError):
                raise
            except Exception as e:  # noqa: BLE001 - Cassandra absente : on prévient l'écran et on réessaie
                log.warning("direct indisponible : %s", e)
                await sock.send_json({"ok": False, "error": "Base de service indisponible"})
            await asyncio.sleep(2)
    except (WebSocketDisconnect, RuntimeError):
        return


if WEB.exists():
    app.mount("/static", StaticFiles(directory=WEB), name="static")


@app.get("/")
def index():
    return FileResponse(WEB / "index.html")
