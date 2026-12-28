"""Accès à Cassandra. Chaque méthode lit une table par sa clé de partition."""
from __future__ import annotations

import datetime as dt
import os
import threading
import time

from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy, ExponentialReconnectionPolicy
from cassandra.query import dict_factory
from cassandra.util import Date

UTC = dt.timezone.utc
SERVICES = ["site-web", "api-paiement", "portail-marchand", "back-office", "authentification", "base-donnees", "stockage-fichiers"]
STREAM_JOBS = ["agregats", "detection", "bronze_web_access", "bronze_auth_events", "bronze_network_flows", "dead_letter"]


def plain(v):
    """Le pilote rend des instants sans fuseau et un type Date à lui, que JSON écrirait comme un objet."""
    if isinstance(v, Date):
        return v.date()
    return v.replace(tzinfo=UTC) if isinstance(v, dt.datetime) and v.tzinfo is None else v


def aware(row: dict) -> dict:
    return {k: plain(v) for k, v in row.items()}


def days_between(start: dt.datetime, end: dt.datetime) -> list[dt.date]:
    n = ((end - dt.timedelta(microseconds=1)).date() - start.date()).days
    return [start.date() + dt.timedelta(days=i) for i in range(n + 1)]


class Store:
    def __init__(self):
        self.lock, self.session, self.prepared, self.cache = threading.Lock(), None, {}, {}

    def connect(self):
        with self.lock:
            if self.session is None:
                profile = ExecutionProfile(load_balancing_policy=DCAwareRoundRobinPolicy("dc1"), row_factory=dict_factory,
                                           request_timeout=8)
                cluster = Cluster([os.environ.get("CASSANDRA_HOST", "localhost")], port=int(os.environ.get("CASSANDRA_PORT", 9042)),
                                  execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=5,
                                  reconnection_policy=ExponentialReconnectionPolicy(1, 10, max_attempts=None))
                self.session = cluster.connect(os.environ.get("SENTINEL_KEYSPACE", "sentinel"))
        return self.session

    def query(self, cql: str, params: list[tuple]) -> list[dict]:
        """Exécute la même requête sur plusieurs partitions en parallèle."""
        s = self.connect()
        if cql not in self.prepared:
            self.prepared[cql] = s.prepare(cql)
        futures = [s.execute_async(self.prepared[cql], p) for p in params]
        return [aware(r) for f in futures for r in f.result()]

    def cached(self, key: str, ttl: float, load):
        hit = self.cache.get(key)
        if hit and time.time() - hit[0] < ttl:
            return hit[1]
        value = load()
        self.cache[key] = (time.time(), value)
        return value

    def state(self) -> dict | None:
        r = self.query("SELECT * FROM serving_state WHERE name=?", [("traffic",)])
        return r[0] if r else None

    def minutes(self, view: str, services: list[str], span: tuple | None) -> list[dict]:
        if not span:
            return []
        table = {"batch": "batch_traffic_minute", "speed": "speed_traffic_minute"}[view]
        return self.query(f"SELECT * FROM {table} WHERE day=? AND service=? AND minute>=? AND minute<?",
                          [(d, s, *span) for d in days_between(*span) for s in services])

    def hours(self, services: list[str], span: tuple | None) -> list[dict]:
        if not span:
            return []
        months = sorted({d.strftime("%Y-%m") for d in days_between(*span)})
        return self.query("SELECT * FROM batch_traffic_hourly WHERE month=? AND service=? AND hour>=? AND hour<?",
                          [(m, s, *span) for m in months for s in services])

    def baseline(self) -> dict:
        def load():
            rows = self.query("SELECT * FROM baseline_by_service WHERE service=?", [(s,) for s in SERVICES])
            return {(r["service"], r["dow"], r["hour"], r["metric"]): (r["median"], r["sigma"]) for r in rows}
        return self.cached("baseline", 60, load)

    def alerts(self, start: dt.datetime, end: dt.datetime) -> list[dict]:
        rows = self.query("SELECT * FROM alerts_by_day WHERE day=? AND window_start>=? AND window_start<=?",
                          [(d, start, end) for d in days_between(start, end + dt.timedelta(minutes=1))])
        return [r for r in rows if r["rule"] and r["last_event"]]

    def attacks(self, start: dt.datetime, end: dt.datetime) -> list[dict]:
        months = sorted({d.strftime("%Y-%m") for d in days_between(start, end)}, reverse=True)
        return self.query("SELECT * FROM batch_attacks WHERE month=? AND started_at>=? AND started_at<?", [(m, start, end) for m in months])

    def ranking(self, kind: str, period: str) -> list[dict]:
        return [r for r in self.query("SELECT * FROM risk_ranking WHERE kind=? AND period=?", [(kind, period)]) if r["entity"]]

    def health(self, job: str, limit: int = 1) -> list[dict]:
        today = dt.datetime.now(UTC).date()
        for day in (today, today - dt.timedelta(days=1)):
            r = self.query(f"SELECT * FROM stream_health WHERE job=? AND day=? LIMIT {int(limit)}", [(job, day)])
            if r:
                return r
        return []

    def quality(self) -> list[dict]:
        out = []
        for layer in ("bronze", "silver", "gold"):
            rows = self.query("SELECT * FROM quality_by_layer WHERE layer=? LIMIT 40", [(layer,)])
            out += [r for r in rows if r["run_at"] == rows[0]["run_at"]]
        return out
