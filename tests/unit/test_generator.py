import datetime as dt
import ipaddress
import json

import numpy as np
import pytest

from generator import defects
from generator.attacks import SCENARIOS, events_between, plan
from generator.model import SOURCES, UTC, NormalTraffic, epoch_ms
from generator.serialize import kafka_value, raw_line

DAY = dt.datetime(2026, 12, 9, 10, tzinfo=UTC)
ALLOWED = [ipaddress.ip_network(n) for n in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24", "198.18.0.0/15", "10.0.0.0/8")]


def sample(seed=1):
    t = NormalTraffic(np.random.default_rng(seed))
    return [e for i in range(30) for evs in t.interval(DAY + dt.timedelta(minutes=i), 60).values() for e in evs]


def test_meme_graine_memes_lignes():
    assert [raw_line(e) for e in sample(3)] == [raw_line(e) for e in sample(3)]
    assert [raw_line(e) for e in sample(3)] != [raw_line(e) for e in sample(4)]


@pytest.mark.parametrize("scenario", SCENARIOS)
def test_adresses_uniquement_dans_les_plages_reservees(scenario):
    rng = np.random.default_rng(5)
    a = plan(rng, scenario, DAY, "x")
    evs = events_between(rng, a, a.start_ms, a.end_ms) + sample()
    ips = {e[k] for e in evs for k in ("src_ip", "dst_ip") if e.get(k)}
    assert all(any(ipaddress.ip_address(i) in n for n in ALLOWED) for i in ips)


def test_la_verite_terrain_n_est_jamais_dans_les_evenements():
    rng = np.random.default_rng(5)
    a = plan(rng, "force_brute", DAY, "SECRET-ID", 300, 60)
    for e in events_between(rng, a, a.start_ms, a.end_ms):
        assert "SECRET-ID" not in raw_line(e) and "force_brute" not in kafka_value(e).decode()


def test_attaque_decoupee_dans_le_temps_sans_debordement():
    rng = np.random.default_rng(5)
    a = plan(rng, "scan_ports", DAY, "x", 120, 100)
    evs = [e for s in range(-5, 130) for e in events_between(rng, a, a.start_ms + s * 1000, a.start_ms + (s + 1) * 1000)]
    assert all(a.start_ms <= e["event_time"] < a.end_ms for e in evs) and 140 < len(evs) < 270


def test_enveloppe_commune():
    seen = set()
    for e in sample():
        d = json.loads(kafka_value(e))
        assert {"event_id", "event_time", "ingest_time", "source_type", "schema_version"} <= set(d)
        assert e["ingest_time"] > e["event_time"] >= epoch_ms(DAY)
        seen.add(d["source_type"])
    assert seen == set(SOURCES)


def test_taux_de_defauts():
    k = defects.draw(np.random.default_rng(0), 200_000)
    for i, name in enumerate(defects.NAMES):
        assert (k == i).mean() == pytest.approx(defects.RATES[name], rel=.15)
