"""Fusion Lambda : la règle qui réunit la vue batch et la vue speed.

    minute <  covered_until  ->  vue batch  (complète, corrigée des retards)
    minute >= covered_until  ->  vue speed  (immédiate, approchée)

Chaque minute appartient à une vue et une seule. Les deux vues ne sont jamais additionnées pour une même minute :
rien n'est compté deux fois, rien n'est oublié à la frontière. Fonctions pures, sans accès à Cassandra.
"""
from __future__ import annotations

import datetime as dt
from collections.abc import Iterable
from dataclasses import dataclass

UTC = dt.timezone.utc
MINUTE, HOUR = dt.timedelta(minutes=1), dt.timedelta(hours=1)
SUMS = ("events", "errors", "auth_failures", "bytes_out")
LATENCIES = ("latency_p50", "latency_p95", "latency_p99")


def floor_minute(t: dt.datetime) -> dt.datetime:
    return t.replace(second=0, microsecond=0)


def floor_hour(t: dt.datetime) -> dt.datetime:
    return t.replace(minute=0, second=0, microsecond=0)


@dataclass(frozen=True)
class Plan:
    """Intervalles semi-ouverts [début, fin[ à lire dans chaque vue ; None si la vue n'est pas concernée."""
    hourly: tuple[dt.datetime, dt.datetime] | None
    batch: list[tuple[dt.datetime, dt.datetime]]
    speed: tuple[dt.datetime, dt.datetime] | None


def plan(start: dt.datetime, end: dt.datetime, covered_until: dt.datetime | None, grain: str = "minute") -> Plan:
    start, end = floor_minute(start), floor_minute(end)
    cu = floor_minute(covered_until) if covered_until else start
    b_end, s_start = min(end, cu), max(start, cu)
    speed = (s_start, end) if s_start < end else None
    if start >= b_end:
        return Plan(None, [], speed)
    if grain == "minute":
        return Plan(None, [(start, b_end)], speed)
    # Au grain horaire, seules les heures entièrement couvertes viennent de la table horaire. L'heure qui contient la
    # frontière est reconstruite à la minute : elle reste juste même pendant qu'un batch est en train de publier.
    h0 = floor_hour(start) if start == floor_hour(start) else floor_hour(start) + HOUR
    h1 = floor_hour(b_end)
    if h0 >= h1:
        return Plan(None, [(start, b_end)], speed)
    edges = [(a, b) for a, b in ((start, h0), (h1, b_end)) if a < b]
    return Plan((h0, h1), edges, speed)


def _in(rows: Iterable[dict], span: tuple | None, key: str) -> Iterable[dict]:
    return [r for r in rows if span and span[0] <= r[key] < span[1]]


def merge(p: Plan, hourly: Iterable[dict], batch: Iterable[dict], speed: Iterable[dict], grain: str = "minute") -> list[dict]:
    """Assemble les lignes lues. Chaque ligne est refiltrée sur son intervalle : lire trop large est sans danger."""
    out: dict[dt.datetime, dict] = {}

    def add(r: dict, t: dt.datetime, origin: str) -> None:
        o = out.setdefault(t, {"t": t, **dict.fromkeys(SUMS, 0), "_w": 0.0, **dict.fromkeys(LATENCIES, 0.0), "origins": set()})
        for c in SUMS:
            o[c] += r.get(c) or 0
        if r.get("latency_p50") is not None:   # moyenne pondérée : un ordre de grandeur, pas un vrai percentile
            w = r.get("events") or 0
            o["_w"] += w
            for c in LATENCIES:
                o[c] += (r.get(c) or 0) * w
        o["origins"].add(origin)

    bucket = floor_minute if grain == "minute" else floor_hour
    for r in _in(hourly, p.hourly, "hour"):
        add(r, r["hour"], "batch")
    seen = set()
    for span in p.batch:
        for r in _in(batch, span, "minute"):
            add(r, bucket(r["minute"]), "batch")
            seen.add((r.get("service"), r["minute"]))
    for r in _in(speed, p.speed, "minute"):
        assert (r.get("service"), r["minute"]) not in seen, "minute lue dans les deux vues"
        add(r, bucket(r["minute"]), "speed")
    for o in out.values():
        w = o.pop("_w")
        for c in LATENCIES:
            o[c] = round(o[c] / w, 1) if w else None
        g = o.pop("origins")
        o["origin"] = "mixte" if len(g) > 1 else g.pop()
    return [out[t] for t in sorted(out)]


def incidents(alerts: Iterable[dict], now: dt.datetime, gap: dt.timedelta = dt.timedelta(minutes=5)) -> list[dict]:
    """Regroupe les fenêtres d'alerte successives d'une même (règle, clé) en incidents lisibles."""
    rows, out = sorted(alerts, key=lambda a: (a["rule"], a["key"], a["window_start"])), []
    for a in rows:
        last = out[-1] if out else None
        if last and (last["rule"], last["key"]) == (a["rule"], a["key"]) and a["window_start"] - last["last_window"] <= gap:
            last["last_window"], last["windows"] = a["window_start"], last["windows"] + 1
            last["events"] += a["events"] or 0
            last["last_event"] = max(last["last_event"], a["last_event"])
            if (a["observed"] or 0) > (last["observed"] or 0):
                last.update({k: a[k] for k in ("observed", "expected", "deviation", "threshold", "error_rate")})
        else:
            out.append({**a, "started_at": a["first_event"], "last_window": a["window_start"], "windows": 1,
                        "events": a["events"] or 0})
    for i in out:
        i["open"] = now - i["last_window"] < dt.timedelta(minutes=3)
    return sorted(out, key=lambda i: i["last_window"], reverse=True)


def baseline_band(baseline: dict, services: list[str], t: dt.datetime, metric: str = "events") -> tuple[float, float] | None:
    """Normale attendue pour une minute : somme des médianes, et écart-type robuste combiné des services."""
    med, var, found = 0.0, 0.0, False
    for s in services:
        b = baseline.get((s, t.isoweekday(), t.hour, metric))
        if b:
            med, var, found = med + b[0], var + b[1] ** 2, True
    return (med, var ** .5) if found else None
