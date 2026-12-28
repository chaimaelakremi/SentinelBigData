"""Chaîne Bronze -> Silver sur de vraies tables Iceberg temporaires : idempotence, déduplication, qualité."""
import datetime as dt

import pytest
from pyspark.sql import functions as F

from batch import silver
from common.config import table
from common.lake import BRONZE_COLS, create_tables, current_snapshot, get_state, read_increment, set_state
from quality.run import check, run
from tests.integration.test_transform import AUTH, FLOW, WEB

NOW = dt.datetime(2026, 12, 9, 12)


def bronze(spark, source, lines, origin="fichier", prefix=""):
    rows = [(f"{prefix}{source}-{i}", l, origin, "f", None, None, None, None, NOW, "t") for i, l in enumerate(lines)]
    spark.createDataFrame(rows, BRONZE_COLS).writeTo(table("bronze", source)).append()


@pytest.fixture(scope="module")
def lake(spark):
    create_tables(spark)
    spark.createDataFrame([("site-web-01", "10.20.1.11", "site-web", 3, "x"), ("authentification-01", "10.20.5.11", "authentification", 5, "x")],
                          "asset_id string, ip string, service string, criticality int, owner string").writeTo(table("silver", "dim_assets")).create()
    spark.createDataFrame([("client1", "admin", "TN")], "account string, role string, usual_country string").writeTo(table("silver", "dim_users")).create()
    spark.createDataFrame([(1, "192.0.2.0", 3221225984, 3221226111, "proxy", 70)],
                          "id int, network string, ip_from bigint, ip_to bigint, category string, score int").writeTo(table("silver", "dim_threat_intel")).create()
    web = [WEB.format(m="GET", s=200, i=f"w{i}") for i in range(5)]
    bronze(spark, "web_access", web + [web[0], web[1][:60]])       # un doublon, une ligne coupée
    bronze(spark, "auth_events", [AUTH, AUTH[:50]])
    bronze(spark, "network_flows", [FLOW])
    return spark


def counts(spark):
    return spark.table(table("silver", "security_events")).count(), spark.table(table("silver", "quarantine")).count()


def test_silver_deduplique_et_isole(lake):
    silver.main("t1")
    assert counts(lake) == (7, 2)


def test_rejouer_le_lot_ne_change_rien(lake):
    before = lake.table(table("silver", "security_events")).orderBy("event_id").collect()
    silver.main("t2", full=True)
    assert counts(lake) == (7, 2)
    assert lake.table(table("silver", "security_events")).orderBy("event_id").collect() == before


def test_doublon_arrive_plus_tard_par_kafka(lake):
    bronze(lake, "auth_events", [AUTH, AUTH.replace('"a1"', '"a2"')], "kafka", "k")
    silver.main("t3")
    assert counts(lake) == (8, 2)


def test_enrichissement(lake):
    t = lake.table(table("silver", "security_events"))
    f = t.where("event_id = 'n1'").first()
    assert (f.asset_id, f.service, f.criticality, f.threat_category) == ("site-web-01", "site-web", 3, "proxy")
    assert t.where("event_id = 'a1'").first().account_role == "admin"


def test_lecture_incrementale_puis_repli_si_instantane_expire(lake):
    name = table("bronze", "network_flows")
    s1 = current_snapshot(lake, name)
    bronze(lake, "network_flows", [FLOW.replace("n1,", "n2,")], prefix="b")
    s2 = current_snapshot(lake, name)
    assert read_increment(lake, name, str(s1), s2).count() == 1
    assert read_increment(lake, name, str(s2), s2) is None
    assert read_increment(lake, name, "12345", s2).count() == 2


def test_etat_mis_a_jour_sans_doublon(lake):
    set_state(lake, x="1")
    set_state(lake, x="2")
    assert get_state(lake, "x") == "2" and lake.table(table("ops", "pipeline_state")).where("name='x'").count() == 1


def test_regle_critique_en_echec_detectee(lake):
    rules = {"silver": [dict(nom="r", dimension="d", table="t", critique=True, seuil="== 0", sql="SELECT count(*) FROM {silver}.security_events WHERE src_ip = '192.0.2.1'"),
                        dict(nom="ok", dimension="d", table="t", critique=True, seuil=">= 1", sql="SELECT count(*) FROM {silver}.security_events")]}
    assert [r["passed"] for r in run(lake, "silver", "t", rules)] == [False, True]


def test_seuils():
    assert check(0, "== 0") and check(.02, "<= 0.03") and not check(None, ">= 0") and not check(5, "< 5")
    assert F is not None
