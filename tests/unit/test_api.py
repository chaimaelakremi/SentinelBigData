"""API avec une base simulée : on teste nos réponses, pas Cassandra."""
import datetime as dt

import pytest
from cassandra.util import Date
from fastapi.testclient import TestClient

from serving.api import main
from serving.api.fusion import MINUTE, floor_minute
from serving.api.store import aware

U = dt.timezone.utc


class FakeStore:
    down = False

    def __init__(self):
        self.now = floor_minute(dt.datetime.now(U))
        self.cu = self.now - 10 * MINUTE

    def state(self):
        if self.down:
            raise ConnectionError("cassandra absente")
        return {"covered_until": self.cu, "batch_id": "b", "published_at": self.cu}

    def minutes(self, view, services, span):
        if not span:
            return []
        n = int((span[1] - span[0]) / MINUTE)
        return [{"service": s, "minute": span[0] + i * MINUTE, "events": 2 if view == "batch" else 3, "errors": 0} for s in services for i in range(n)]

    def hours(self, services, span): return []
    def baseline(self): return {}
    def health(self, job, limit=1): return []
    def quality(self): return []
    def ranking(self, kind, period): return [{"rank": 1, "entity": "192.0.2.1", "score": 9.0, "detail": {}}]

    def alerts(self, a, b):
        t = self.now - 2 * MINUTE
        return [dict(rule="force_brute", key="192.0.2.9|client1", severity="elevee", source="192.0.2.9", target="client1", service="authentification",
                     window_start=t, first_event=t, last_event=t, events=20, observed=20.0, expected=None, deviation=None, threshold=8.0, error_rate=1.0)]


@pytest.fixture
def client(monkeypatch):
    s = FakeStore()
    monkeypatch.setattr(main, "store", s)
    return TestClient(main.app, raise_server_exceptions=False), s


def test_trafic_bascule_a_la_frontiere(client):
    c, s = client
    r = c.get("/api/traffic", params={"service": "site-web", "grain": "minute", "start": (s.now - 20 * MINUTE).isoformat(), "end": s.now.isoformat()}).json()
    assert [p["events"] for p in r["points"]] == [2] * 10 + [3] * 10


def test_alerte_expliquee_et_filtrable(client):
    c, _ = client
    a = c.get("/api/alerts").json()
    assert a[0]["explication"].startswith("20 échecs de connexion") and a[0]["open"]
    assert c.get("/api/alerts", params={"text": "client2"}).json() == []
    assert c.get("/api/alerts", params={"severity": "critique"}).json() == []


@pytest.mark.parametrize("url,code", [("/api/traffic?service=inconnu", 404), ("/api/traffic?grain=jour", 422), ("/api/risk?kind=x", 422),
                                      ("/api/traffic?grain=minute&start=2026-01-01T00:00:00&end=2026-02-01T00:00:00", 422)])
def test_entrees_invalides(client, url, code):
    assert client[0].get(url).status_code == code


def test_panne_de_cassandra_annoncee_en_503(client):
    c, s = client
    s.down = True
    r = c.get("/api/live")
    assert r.status_code == 503 and "indisponible" in r.json()["detail"]


def test_websocket_envoie_puis_signale_la_panne(client):
    c, s = client
    with c.websocket_connect("/ws/live") as ws:
        assert ws.receive_json()["data"]["open_incidents"] == 1
        s.down = True
        assert ws.receive_json()["ok"] is False


def test_types_de_cassandra_rendus_en_types_python():
    r = aware({"day": Date(dt.date(2026, 12, 28)), "ts": dt.datetime(2026, 12, 28, 14, 5), "events": 3})
    assert r == {"day": dt.date(2026, 12, 28), "ts": dt.datetime(2026, 12, 28, 14, 5, tzinfo=U), "events": 3}
