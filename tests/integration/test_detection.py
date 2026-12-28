import datetime as dt

import pytest
from pyspark.sql import functions as F

from batch.gold import attack_summary, compute_baseline, detect
from common.config import detection_rules
from common.metrics import evaluate
from common.parsing import UNIFIED

T = dt.datetime(2026, 12, 9, 10)
SCHEMA = "event_time timestamp, ingest_time timestamp, " + ", ".join(f"{c} {t}" for c, t in UNIFIED.items())


def ev(i, source, sec=0, **k):
    d = dict.fromkeys(UNIFIED)
    d.update(event_id=f"e{i}", source_type=source, src_ip="192.0.2.1", **k)
    t = T + dt.timedelta(seconds=sec)
    return (t, t, *[d[c] for c in UNIFIED])


def login(i, sec=0, ip="192.0.2.1", acc="client1", ok=False):
    r = list(ev(i, "auth_events", sec, service="authentification", asset_id="authentification-01", account=acc, outcome="success" if ok else "failure"))
    r[2 + list(UNIFIED).index("src_ip")] = ip
    return tuple(r)


@pytest.fixture(scope="module")
def baseline(spark):
    rows = [(s, d, h, m, 10.0 if m == "events" else 0.0, 1.0, 3.2 if m != "bytes_out" else 5e6)
            for s in ("authentification", "site-web", "stockage-fichiers") for d in range(1, 8) for h in (4, 10) for m in ("events", "auth_failures", "bytes_out", "errors")]
    return spark.createDataFrame(rows, "service string, dow int, hour int, metric string, median double, mad double, sigma double").cache()


def run(spark, baseline, rows):
    return {r.rule: r for r in detect(spark.createDataFrame(rows, SCHEMA), baseline, detection_rules()).collect()}


def test_force_brute_au_seuil_exact(spark, baseline):
    assert "force_brute" not in run(spark, baseline, [login(i, i) for i in range(7)])
    d = run(spark, baseline, [login(i, i) for i in range(8)])["force_brute"]
    assert (d.observed, d.threshold, d.target, d.source) == (8.0, 8.0, "client1", "192.0.2.1")


def test_credential_stuffing_exige_plusieurs_sources(spark, baseline):
    un = [login(i, i % 60, acc=f"c{i}") for i in range(40)]
    assert "credential_stuffing" not in run(spark, baseline, un)
    assert "credential_stuffing" in run(spark, baseline, [login(i, i % 60, ip=f"192.0.2.{i % 20 + 1}", acc=f"c{i}") for i in range(40)])


def test_un_pic_sain_ne_declenche_rien_mais_un_pic_en_erreur_si(spark, baseline):
    def web(n, bad):
        return [ev(i, "web_access", i % 60, service="site-web", asset_id="site-web-01", status_code=500 if i < bad else 200, outcome="x",
                   target=f"/p{i}") for i in range(n)]
    assert run(spark, baseline, web(200, 4)) == {}
    d = run(spark, baseline, web(200, 80))["ecart_normale"]
    assert d.expected == 10.0 and d.deviation > 6


def test_une_estimation_ne_depasse_jamais_le_nombre_d_evenements(spark, baseline):
    # HyperLogLog peut rendre 15 ports pour 14 événements : l'alerte serait fausse. Et 49 pour 48 : l'écran serait absurde.
    agg = spark.createDataFrame(
        [(T, "scan_ports", ip, n, float(n), 0, d, 0, "a", "site-web", ip, T, T, T) for ip, n, d in (("192.0.2.1", 14, 15), ("192.0.2.2", 48, 49))],
        "window_start timestamp, rule string, key string, n long, total double, flags long, distinct1 long, distinct2 long, target string, "
        "service string, src_ip string, first_event timestamp, last_event timestamp, last_ingest timestamp")
    assert [(r.source, r.observed) for r in evaluate(agg, baseline, detection_rules()).collect()] == [("192.0.2.2", 48.0)]


def test_exfiltration_comparee_a_la_normale(spark, baseline):
    def out(mb):
        r = list(ev(1, "network_flows", service="stockage-fichiers", asset_id="stockage-fichiers-01", dst_ip="203.0.113.5", bytes=int(mb * 1e6), outcome="SF"))
        r[2 + list(UNIFIED).index("src_ip")] = "10.20.7.11"
        return [tuple(r)]
    assert run(spark, baseline, out(45)) == {}
    assert "exfiltration" in run(spark, baseline, out(300))


def test_attaque_lente_visible_seulement_sur_des_heures(spark, baseline):
    rows = [login(i, i * 180) for i in range(60)]
    d = run(spark, baseline, rows)
    assert set(d) == {"attaque_lente"}


def test_meme_alerte_meme_identifiant(spark, baseline):
    rows = [login(i, i) for i in range(20)]
    a, b = run(spark, baseline, rows)["force_brute"], run(spark, baseline, rows[::-1])["force_brute"]
    assert a.alert_id == b.alert_id


def test_fenetres_voisines_regroupees_en_une_attaque(spark, baseline):
    rows = [login(m * 100 + i, m * 60 + i) for m in (0, 1, 2, 40) for i in range(10)]
    det = detect(spark.createDataFrame(rows, SCHEMA), baseline, detection_rules()).where("rule='force_brute'")
    out = attack_summary(det).orderBy("started_at").collect()
    assert [(r.windows, r.events) for r in out] == [(3, 30), (1, 10)]


def test_reference_resiste_a_une_attaque_passee_et_compte_les_zeros(spark):
    lo, weeks = dt.datetime(2026, 11, 2), 8
    rows = []
    for w in range(weeks):
        for m in range(60):
            v = 5000 if (w == 3 and m < 40) else 20
            rows.append((lo + dt.timedelta(weeks=w, hours=10, minutes=m), "s", v, 0, 0, 0))
    df = spark.createDataFrame(rows, "minute timestamp, service string, events long, errors long, auth_failures long, bytes_out long")
    b = compute_baseline(df, lo, lo + dt.timedelta(weeks=weeks))
    at10 = b.where("dow = 1 AND hour = 10 AND metric = 'events'").first()
    assert (at10.median, at10.minutes) == (20.0, 480) and at10.sigma < 6
    assert b.where("dow = 2 AND hour = 10 AND metric = 'events'").first().median == 0
    assert b.count() == 7 * 24 * 4
