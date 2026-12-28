"""Règle de fusion : le test le plus important du projet."""
import datetime as dt
import random

import pytest

from serving.api import fusion as f

U = dt.timezone.utc
T0 = dt.datetime(2026, 12, 1, tzinfo=U)
M = f.MINUTE


def minutes(a, b, view):
    n = int((b - a) / M)
    return [{"service": "s", "minute": a + i * M, "events": 1, "errors": 0, "auth_failures": 0, "bytes_out": 0, "view": view} for i in range(n)]


def hours(a, b):
    n = int((b - a) / f.HOUR)
    return [{"service": "s", "hour": a + i * f.HOUR, "events": 60, "errors": 0, "auth_failures": 0, "bytes_out": 0} for i in range(n)]


@pytest.mark.parametrize("grain", ["minute", "hour"])
def test_chaque_minute_comptee_une_fois_quelle_que_soit_la_frontiere(grain):
    """Les deux vues contiennent TOUTES les minutes : seule la règle évite le double compte."""
    rng = random.Random(1)
    lo, hi = T0 - dt.timedelta(days=1), T0 + dt.timedelta(days=3)
    b, s, h = minutes(lo, hi, "batch"), minutes(lo, hi, "speed"), hours(lo, hi)
    for _ in range(150):
        start = T0 + rng.randrange(0, 2000) * M
        end = start + rng.randrange(1, 1500) * M
        cu = T0 + rng.randrange(-300, 4000) * M + dt.timedelta(seconds=rng.randrange(60))
        out = f.merge(f.plan(start, end, cu, grain), h, b, s, grain)
        assert sum(r["events"] for r in out) == (end - start) / M


def test_la_minute_frontiere_appartient_au_speed():
    p = f.plan(T0, T0 + 10 * M, T0 + 4 * M)
    out = f.merge(p, [], minutes(T0, T0 + 10 * M, "b"), minutes(T0, T0 + 10 * M, "s"))
    assert [r["origin"] for r in out] == ["batch"] * 4 + ["speed"] * 6


def test_sans_batch_tout_vient_du_speed():
    p = f.plan(T0, T0 + 5 * M, None)
    assert p.batch == [] and p.speed == (T0, T0 + 5 * M)


def test_un_retard_corrige_par_le_batch_remplace_la_valeur_du_speed():
    speed, batch = minutes(T0, T0 + M, "s"), [{**minutes(T0, T0 + M, "b")[0], "events": 41}]
    avant = f.merge(f.plan(T0, T0 + M, T0), [], batch, speed)
    apres = f.merge(f.plan(T0, T0 + M, T0 + M), [], batch, speed)
    assert (avant[0]["events"], apres[0]["events"]) == (1, 41)


def test_heure_a_cheval_marquee_mixte():
    p = f.plan(T0, T0 + f.HOUR, T0 + 30 * M, "hour")
    out = f.merge(p, [], minutes(T0, T0 + f.HOUR, "b"), minutes(T0, T0 + f.HOUR, "s"), "hour")
    assert len(out) == 1 and out[0]["origin"] == "mixte" and out[0]["events"] == 60


def alert(i, rule="r", key="k", obs=1.0):
    t = T0 + i * M
    return dict(rule=rule, key=key, window_start=t, first_event=t, last_event=t, events=2, observed=obs, expected=None,
                deviation=None, threshold=1, error_rate=0)


def test_incidents_regroupes_puis_separes():
    out = f.incidents([alert(0), alert(1, obs=9), alert(2), alert(30), alert(0, key="autre")], T0 + 31 * M)
    assert len(out) == 3
    first = next(i for i in out if i["windows"] == 3)
    assert first["events"] == 6 and first["observed"] == 9 and not first["open"]
    assert next(i for i in out if i["last_window"] == T0 + 30 * M)["open"]


def test_bande_du_normal_combine_les_services():
    base = {("a", 2, 0, "events"): (10.0, 3.0), ("b", 2, 0, "events"): (5.0, 4.0)}
    assert f.baseline_band(base, ["a", "b"], T0) == (15.0, 5.0)
    assert f.baseline_band(base, ["c"], T0) is None
