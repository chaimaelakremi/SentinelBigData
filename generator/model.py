"""Modèle de ChimouPay (entreprise fictive) : services, serveurs, comptes et trafic normal.

Le même code produit l'historique et le flux temps réel. C'est voulu : la référence du normal
apprise sur l'historique n'a de sens que si le flux suit la même loi.
"""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

import numpy as np

UTC = dt.timezone.utc
SOURCES = ("web_access", "auth_events", "network_flows")
TOPICS = {"web_access": "web-access", "auth_events": "auth-events", "network_flows": "network-flows"}

# (service, criticité 1-5, propriétaire, nombre de serveurs, port)
SERVICES = [
    ("site-web", 3, "Equipe Web", 4, 443),
    ("api-paiement", 5, "Equipe Paiement", 4, 443),
    ("portail-marchand", 4, "Equipe Marchands", 3, 443),
    ("back-office", 4, "Equipe Interne", 2, 443),
    ("authentification", 5, "Equipe Securite", 3, 443),
    ("base-donnees", 5, "Equipe Donnees", 3, 5432),
    ("stockage-fichiers", 3, "Equipe Infra", 2, 9000),
]
SERVICE_NAMES = [s[0] for s in SERVICES]


@dataclass(frozen=True)
class Asset:
    asset_id: str
    ip: str
    service: str
    criticality: int
    owner: str
    port: int


ASSETS: list[Asset] = [
    Asset(f"{name}-{n:02d}", f"10.20.{i + 1}.{n + 10}", name, crit, owner, port)
    for i, (name, crit, owner, count, port) in enumerate(SERVICES)
    for n in range(1, count + 1)
]
ASSETS_BY_SERVICE = {s: [a for a in ASSETS if a.service == s] for s in SERVICE_NAMES}

# Intensité moyenne (événements par minute) avant modulation horaire.
RATE_PER_MIN = {"web_access": 28.0, "auth_events": 8.0, "network_flows": 20.0}

# Profil horaire à Tunis (UTC+1 toute l'année), ramené à une moyenne de 1.
_H = np.array([.25, .18, .14, .12, .14, .25, .5, .85, 1.25, 1.5, 1.6, 1.55,
               1.35, 1.3, 1.45, 1.55, 1.55, 1.45, 1.4, 1.5, 1.6, 1.4, .95, .5])
HOUR_PROFILE = _H / _H.mean()
_D = np.array([1.1, 1.1, 1.08, 1.05, 1.0, .8, .75])  # lundi -> dimanche
DAY_PROFILE = _D / _D.mean()

WEB_SERVICES = ["site-web", "api-paiement", "portail-marchand", "back-office"]
WEB_WEIGHTS = np.array([.45, .30, .15, .10])
PATHS = {
    "site-web": ["/", "/tarifs", "/aide", "/inscription", "/connexion", "/blog", "/contact", "/securite",
                 "/static/app.css", "/static/app.js", "/static/logo.svg"] + [f"/blog/article-{i}" for i in range(1, 60)],
    "api-paiement": ["/v1/paiements", "/v1/paiements/statut", "/v1/jetons", "/v1/remboursements", "/v1/devises",
                     "/v1/webhooks", "/v1/clients"] + [f"/v1/paiements/{i}" for i in range(1000, 1080)],
    "portail-marchand": ["/tableau-de-bord", "/ventes", "/factures", "/virements", "/profil", "/export"]
                        + [f"/ventes/{i}" for i in range(1, 50)],
    "back-office": ["/dossiers", "/litiges", "/rapports", "/clients"] + [f"/dossiers/{i}" for i in range(1, 40)],
}
LATENCY_MEDIAN = {"site-web": 45.0, "api-paiement": 120.0, "portail-marchand": 80.0, "back-office": 95.0}
AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/131.0", "Mozilla/5.0 (Linux; Android 14) Chrome/131.0 Mobile",
    "Mozilla/5.0 (iPhone; CPU iPhone OS 18_1) Safari/605.1", "Mozilla/5.0 (X11; Linux x86_64) Firefox/133.0",
    "ChimouPay-Android/4.2", "ChimouPay-iOS/4.2", "MarchandSDK/2.8",
]
AGENT_WEIGHTS = np.array([.28, .24, .14, .08, .12, .08, .06])

N_USERS, N_CLIENT_IPS = 5000, 20000
COUNTRIES = ["TN", "FR", "DZ", "MA", "IT", "DE", "LY"]
COUNTRY_WEIGHTS = np.array([.78, .08, .04, .04, .03, .02, .01])


def _zipf(n: int, s: float) -> np.ndarray:
    w = 1.0 / np.arange(1, n + 1) ** s
    return w / w.sum()


def _client_ips() -> list[str]:
    """Clients normaux dans 198.18.0.0/15, plage réservée aux tests (RFC 2544)."""
    picks = np.random.default_rng(1).choice(2 ** 17, size=N_CLIENT_IPS, replace=False)
    base = (198 << 24) + (18 << 16)
    return [".".join(str(((base + int(p)) >> s) & 255) for s in (24, 16, 8, 0)) for p in picks]


CLIENT_IPS = np.array(_client_ips())
CLIENT_IP_P = _zipf(N_CLIENT_IPS, 0.75)
USER_P = _zipf(N_USERS, 0.6)
PATH_P = {s: _zipf(len(p), 1.1) for s, p in PATHS.items()}
USER_COUNTRY = np.random.default_rng(2).choice(COUNTRIES, size=N_USERS, p=COUNTRY_WEIGHTS)

CALL_CENTER_IP = "198.18.200.1"     # une seule adresse pour tout un centre d'appels (NAT)
CRAWLER_IP = "198.18.7.7"           # robot d'indexation légitime qui suit des liens morts
INVENTORY_IP = "10.30.0.5"          # inventaire réseau interne, chaque lundi
BACKUP_DEST = "203.0.113.250"       # sauvegarde externalisée quotidienne


def account(i: int) -> str:
    return f"client{i:05d}" if i >= 60 else f"agent{i:03d}"


def epoch_ms(t: dt.datetime) -> int:
    return int(t.timestamp() * 1000)


def iso(ms: int) -> str:
    t = dt.datetime.fromtimestamp(ms / 1000, UTC)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def campaigns(day: dt.date) -> list[tuple[int, int, float]]:
    """Campagnes commerciales du jour : (minute de début UTC, durée, facteur). Fonction de la date seule."""
    rng = np.random.default_rng(day.toordinal())
    if rng.random() < 0.15:
        return [(int(rng.integers(8 * 60, 19 * 60)), int(rng.integers(60, 180)), float(rng.uniform(2.5, 4.0)))]
    return []


def intensity(minute: dt.datetime, source: str) -> float:
    """Facteur multiplicatif du trafic normal pour une minute donnée (1 = moyenne)."""
    local = minute + dt.timedelta(hours=1)
    frac = local.minute / 60
    h = HOUR_PROFILE[local.hour] * (1 - frac) + HOUR_PROFILE[(local.hour + 1) % 24] * frac
    f = h * DAY_PROFILE[local.weekday()]
    m = minute.hour * 60 + minute.minute
    for start, length, factor in campaigns(minute.date()):
        if start <= m < start + length:
            f *= factor if source != "auth_events" else 1 + (factor - 1) * 0.6
    tomorrow = (local + dt.timedelta(days=1)).day
    if (local.day >= 29 or tomorrow == 1) and 8 <= local.hour < 19:   # paiements de fin de mois
        f *= 1.7
    return float(f)


class NormalTraffic:
    """Trafic légitime. Chaque événement est un dict, sérialisé plus tard selon sa source."""

    def __init__(self, rng: np.random.Generator, scale: float = 1.0):
        self.rng, self.scale = rng, scale

    def _ids(self, n: int, prefix: str) -> list[str]:
        return [f"{prefix}{v:016x}" for v in self.rng.integers(0, 2 ** 63, size=n)]

    def _common(self, n: int, start_ms: int, span_ms: int, source: str) -> list[dict]:
        t = np.sort(self.rng.integers(0, span_ms, size=n)) + start_ms
        delay = np.minimum(self.rng.lognormal(5.3, .7, size=n), 4000).astype(int) + 20
        ids = self._ids(n, source[0])
        return [{"event_id": ids[i], "event_time": int(t[i]), "ingest_time": int(t[i] + delay[i]),
                 "source_type": source} for i in range(n)]

    def _ips(self, n: int) -> np.ndarray:
        ips = self.rng.choice(CLIENT_IPS, size=n, p=CLIENT_IP_P)
        return np.where(self.rng.random(n) < .03, CALL_CENTER_IP, ips)

    def interval(self, start: dt.datetime, seconds: float) -> dict[str, list[dict]]:
        """Événements normaux de [start, start + seconds[, avec seconds <= 60 dans une même minute."""
        s_ms, span = epoch_ms(start), max(1, int(seconds * 1000))
        out: dict[str, list[dict]] = {}
        for source in SOURCES:
            lam = RATE_PER_MIN[source] * intensity(start, source) * seconds / 60 * self.scale
            n = int(self.rng.poisson(lam))
            out[source] = getattr(self, "_" + source)(n, s_ms, span)
        self._special(start, seconds, s_ms, span, out)
        return out

    def _web_access(self, n: int, s_ms: int, span: int) -> list[dict]:
        r, ev = self.rng, self._common(n, s_ms, span, "web_access")
        svc = r.choice(len(WEB_SERVICES), size=n, p=WEB_WEIGHTS)
        ips, users = self._ips(n), r.choice(N_USERS, size=n, p=USER_P)
        status = r.choice([200, 304, 404, 401, 403, 500, 503], size=n, p=[.905, .045, .025, .01, .005, .007, .003])
        size, lat = r.lognormal(8.2, 1.1, size=n), r.lognormal(0, .55, size=n)
        agent, logged = r.choice(len(AGENTS), size=n, p=AGENT_WEIGHTS), r.random(n) < .55
        post, u = r.random(n), r.random(n)
        for i, e in enumerate(ev):
            s = WEB_SERVICES[svc[i]]
            pool = ASSETS_BY_SERVICE[s]
            path = PATHS[s][int(np.searchsorted(_PATH_CDF[s], u[i]))]
            st = int(status[i])
            if st == 404:
                path = f"/ancien/{int(u[i] * 500)}"
            e.update(service=s, asset_id=pool[int(u[i] * 1e6) % len(pool)].asset_id, src_ip=str(ips[i]),
                     account=account(int(users[i])) if logged[i] else None,
                     method="POST" if (s == "api-paiement" and post[i] < .5) else "GET", path=path, status=st,
                     bytes=0 if st == 304 else int(size[i]), user_agent=AGENTS[agent[i]],
                     latency_ms=round(float(LATENCY_MEDIAN[s] * lat[i] * (3 if st >= 500 else 1)), 1))
        return ev

    def _auth_events(self, n: int, s_ms: int, span: int) -> list[dict]:
        r, ev = self.rng, self._common(n, s_ms, span, "auth_events")
        users, ips = r.choice(N_USERS, size=n, p=USER_P), self._ips(n)
        ok, method = r.random(n) > .045, r.choice(["password", "otp", "token"], size=n, p=[.7, .2, .1])
        agent, pool = r.choice(len(AGENTS), size=n, p=AGENT_WEIGHTS), ASSETS_BY_SERVICE["authentification"]
        travel = r.random(n) < .01
        for i, e in enumerate(ev):
            uid = int(users[i])
            e.update(service="authentification", asset_id=pool[uid % len(pool)].asset_id, src_ip=str(ips[i]),
                     account=account(uid), result="success" if ok[i] else "failure", auth_method=str(method[i]),
                     user_agent=AGENTS[agent[i]], country="FR" if travel[i] else str(USER_COUNTRY[uid]))
        return ev

    def _network_flows(self, n: int, s_ms: int, span: int) -> list[dict]:
        r, ev = self.rng, self._common(n, s_ms, span, "network_flows")
        kind, ips = r.random(n), self._ips(n)
        pick, sport = r.integers(0, 10 ** 6, size=n), r.integers(1024, 65535, size=n)
        size, dur, bad = r.lognormal(9.0, 1.4, size=n), r.lognormal(5.5, 1.2, size=n), r.random(n)
        for i, e in enumerate(ev):
            if kind[i] < .60:      # client vers service exposé
                a = ASSETS[pick[i] % 16]
                src, dst, port = str(ips[i]), a.ip, a.port
            elif kind[i] < .95:    # service applicatif vers base ou stockage
                a = ASSETS[pick[i] % 16]
                b = ASSETS[16 + pick[i] % 5]
                src, dst, port = a.ip, b.ip, b.port
            else:                  # sortie légitime : mises à jour, partenaires bancaires
                a = ASSETS[pick[i] % len(ASSETS)]
                src, dst, port = a.ip, f"203.0.113.{200 + pick[i] % 20}", 443
            state = "SF" if bad[i] > .012 else ("REJ" if bad[i] < .006 else "S0")
            b_ = int(size[i]) if state == "SF" else 60
            e.update(src_ip=src, src_port=int(sport[i]), dst_ip=dst, dst_port=port, protocol="TCP", bytes=b_,
                     packets=max(1, b_ // 900), duration_ms=int(dur[i]), state=state)
        return ev

    def _special(self, start: dt.datetime, seconds: float, s_ms: int, span: int, out: dict) -> None:
        """Comportements légitimes mais trompeurs, pour que l'évaluation de la détection soit honnête."""
        r, share = self.rng, seconds / 60
        if start.hour == 1 and start.minute < 25:                      # sauvegarde quotidienne
            for e in self._common(int(r.poisson(4 * share)), s_ms, span, "network_flows"):
                b = int(r.normal(35e6, 4e6))
                e.update(src_ip="10.20.7.11", src_port=int(r.integers(1024, 65535)), dst_ip=BACKUP_DEST, dst_port=443,
                         protocol="TCP", bytes=b, packets=b // 1400, duration_ms=int(r.integers(5000, 50000)), state="SF")
                out["network_flows"].append(e)
        if start.weekday() == 0 and start.hour == 2 and start.minute < 6:   # inventaire interne
            for e in self._common(int(r.poisson(30 * share)), s_ms, span, "network_flows"):
                a = ASSETS[int(r.integers(len(ASSETS)))]
                e.update(src_ip=INVENTORY_IP, src_port=int(r.integers(1024, 65535)), dst_ip=a.ip,
                         dst_port=int(r.choice([22, 80, 443, 3306, 5432, 6379, 8080, 9000, 9090, 9200])), protocol="TCP",
                         bytes=60, packets=1, duration_ms=3, state="SF" if r.random() < .3 else "REJ")
                out["network_flows"].append(e)
        if start.hour in (3, 4, 13):                                    # robot d'indexation
            for e in self._common(int(r.poisson(7 * share)), s_ms, span, "web_access"):
                dead = r.random() < .5
                e.update(service="site-web", asset_id="site-web-01", src_ip=CRAWLER_IP, account=None, method="GET",
                         path=f"/ancien/{int(r.integers(900))}" if dead else f"/blog/article-{int(r.integers(1, 60))}",
                         status=404 if dead else 200, bytes=900, user_agent="IndexBot/1.0", latency_ms=40.0)
                out["web_access"].append(e)


_PATH_CDF = {}
for _s, _p in PATH_P.items():
    _c = np.cumsum(_p)
    _c[-1] = 1.0
    _PATH_CDF[_s] = _c
