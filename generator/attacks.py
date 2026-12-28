"""Scénarios d'attaque simulés. Purement textuel : ce module fabrique des lignes de journal, rien d'autre.

Les adresses attaquantes viennent des plages réservées à la documentation (RFC 5737) et aux tests (RFC 2544).
"""
from __future__ import annotations

import datetime as dt
from dataclasses import asdict, dataclass, field

import numpy as np

from .model import AGENTS, ASSETS, ASSETS_BY_SERVICE, CLIENT_IPS, N_USERS, account, epoch_ms

SCENARIOS = ("force_brute", "credential_stuffing", "scan_ports", "balayage_web", "exfiltration", "attaque_lente")

SCAN_PATHS = ["/admin", "/.env", "/backup.zip", "/wp-login.php", "/phpmyadmin", "/config.old", "/.git/config",
              "/server-status", "/api/debug", "/test", "/old", "/db.sql", "/console", "/actuator"]
INJECTION_PATHS = ["/recherche?q=%27%20OR%201%3D1--", "/produit?id=1%20UNION%20SELECT%20null",
                   "/fichier?nom=../../../../etc/passwd", "/commentaire?t=%3Cscript%3Ealert(1)%3C/script%3E"]


@dataclass
class Attack:
    attack_id: str
    scenario: str
    start_ms: int
    end_ms: int
    src_ips: list[str]
    target: str
    rate_per_min: float
    params: dict = field(default_factory=dict)
    events: int = 0

    def record(self) -> dict:
        return asdict(self)


def _doc_ip(rng: np.random.Generator) -> str:
    # 203.0.113.200 et au-delà sont réservées aux partenaires légitimes du modèle.
    net, top = [("192.0.2", 254), ("198.51.100", 254), ("203.0.113", 190)][int(rng.integers(3))]
    return f"{net}.{int(rng.integers(1, top))}"


def _attacker_ip(rng: np.random.Generator) -> str:
    """Une fois sur deux, l'attaquant sort de la même plage que les clients : l'adresse ne trahit rien."""
    return _doc_ip(rng) if rng.random() < .5 else str(rng.choice(CLIENT_IPS[2000:]))


def _loguniform(rng: np.random.Generator, lo: float, hi: float) -> float:
    return float(np.exp(rng.uniform(np.log(lo), np.log(hi))))


def plan(rng: np.random.Generator, scenario: str, start: dt.datetime, attack_id: str,
         duration_s: float | None = None, intensity: float | None = None) -> Attack:
    """Tire les paramètres d'une attaque. L'intensité varie largement : certaines passent sous les seuils."""
    ranges = {  # (débit min, max par minute), (durée min, max en minutes)
        "force_brute": ((6, 120), (5, 30)), "credential_stuffing": ((25, 220), (10, 30)),
        "scan_ports": ((8, 200), (2, 12)), "balayage_web": ((8, 200), (5, 20)),
        "exfiltration": ((3, 12), (10, 40)), "attaque_lente": ((.25, .5), (360, 720)),
    }[scenario]
    rate = intensity or _loguniform(rng, *ranges[0])
    dur = duration_s if duration_s is not None else float(rng.uniform(*ranges[1])) * 60
    params: dict = {}
    ips = [_attacker_ip(rng)]
    if scenario in ("force_brute", "attaque_lente"):
        target = account(int(rng.integers(N_USERS)))
    elif scenario == "credential_stuffing":
        ips = sorted({_attacker_ip(rng) for _ in range(int(rng.integers(40, 150)))})
        target = "authentification"
    elif scenario == "scan_ports":
        target = ASSETS[int(rng.integers(len(ASSETS)))].asset_id
    elif scenario == "balayage_web":
        target = ["site-web", "api-paiement", "portail-marchand"][int(rng.integers(3))]
    else:
        asset = ASSETS[int(rng.integers(len(ASSETS)))]
        target, params["dst_ip"] = asset.asset_id, _doc_ip(rng)
        params["mb_per_flow"] = _loguniform(rng, 6, 40)
        ips = [asset.ip]
    s = epoch_ms(start)
    return Attack(attack_id, scenario, s, s + int(dur * 1000), ips, target, round(rate, 2), params)


def events_between(rng: np.random.Generator, a: Attack, lo_ms: int, hi_ms: int) -> list[dict]:
    """Événements de l'attaque dans [lo, hi[ ; appelable pour tout l'historique ou seconde par seconde."""
    lo, hi = max(lo_ms, a.start_ms), min(hi_ms, a.end_ms)
    if hi <= lo:
        return []
    n = int(rng.poisson(a.rate_per_min * (hi - lo) / 60000))
    out = []
    for t in np.sort(rng.integers(lo, hi, size=n)):
        e = {"event_time": int(t), "ingest_time": int(t) + int(rng.integers(30, 600))}
        e.update(_one(rng, a))
        e["event_id"] = f"{e['source_type'][0]}{int(rng.integers(0, 2 ** 63)):016x}"
        out.append(e)
    a.events += len(out)
    return out


def _one(rng: np.random.Generator, a: Attack) -> dict:
    ip = a.src_ips[int(rng.integers(len(a.src_ips)))]
    if a.scenario in ("force_brute", "attaque_lente", "credential_stuffing"):
        stuffing = a.scenario == "credential_stuffing"
        acc = account(int(rng.integers(N_USERS))) if stuffing else a.target
        pool = ASSETS_BY_SERVICE["authentification"]
        ok = stuffing and rng.random() < .01
        return dict(source_type="auth_events", service="authentification", asset_id=pool[int(rng.integers(3))].asset_id,
                    src_ip=ip, account=acc, result="success" if ok else "failure", auth_method="password",
                    user_agent=AGENTS[int(rng.integers(4))], country="TN" if rng.random() < .3 else "DE")
    if a.scenario == "scan_ports":
        dst = next(x for x in ASSETS if x.asset_id == a.target)
        return dict(source_type="network_flows", src_ip=ip, src_port=int(rng.integers(1024, 65535)), dst_ip=dst.ip,
                    dst_port=int(rng.integers(1, 10000)), protocol="TCP", bytes=60, packets=1,
                    duration_ms=int(rng.integers(1, 20)), state="REJ" if rng.random() < .8 else "S0")
    if a.scenario == "balayage_web":
        inj = rng.random() < .15
        path = INJECTION_PATHS[int(rng.integers(4))] if inj else \
            f"{SCAN_PATHS[int(rng.integers(len(SCAN_PATHS)))]}{int(rng.integers(40)) or ''}"
        pool = ASSETS_BY_SERVICE[a.target]
        return dict(source_type="web_access", service=a.target, asset_id=pool[int(rng.integers(len(pool)))].asset_id,
                    src_ip=ip, account=None, method="GET", path=path,
                    status=int(rng.choice([404, 403, 400, 200], p=[.75, .12, .08, .05])), bytes=320,
                    user_agent=AGENTS[3], latency_ms=round(float(rng.uniform(5, 40)), 1))
    b = int(a.params["mb_per_flow"] * 1e6 * rng.uniform(.8, 1.2))
    return dict(source_type="network_flows", src_ip=ip, src_port=int(rng.integers(1024, 65535)),
                dst_ip=a.params["dst_ip"], dst_port=443, protocol="TCP", bytes=b, packets=b // 1400,
                duration_ms=int(rng.integers(2000, 40000)), state="SF")
