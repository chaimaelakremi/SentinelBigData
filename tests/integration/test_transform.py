import datetime as dt

from pyspark.sql import functions as F

from common.parsing import parse_file_lines, parse_json, reject_reason

WEB = ('192.0.2.1 - client00001 [09/Dec/2026:10:00:00 +0000] "{m} / HTTP/1.1" {s} 12 "-" "UA x" host=site-web asset=site-web-01 '
       'latency_ms=3.5 req_id={i} ingest=2026-12-09T10:00:00.500Z v=1')
FLOW = "n1,2026-12-09T10:00:00.000Z,2026-12-09T10:00:01.000Z,192.0.2.1,1,10.20.1.11,443,tcp,60,1,3,SF,1"
AUTH = ('{"event_id":"a1","event_time":"2026-12-09T10:00:00.250Z","ingest_time":"2026-12-09T10:00:01.000Z","source_type":"auth_events",'
        '"schema_version":2,"service":"authentification","asset_id":"authentification-01","src_ip":"192.0.2.1","account":"client1",'
        '"result":"FAILURE","auth_method":"password","country":"TN"}')


def reasons(spark, parse, source, lines):
    df = spark.createDataFrame([(l,) for l in lines], "raw string")
    return [r[0] for r in parse(df, source).withColumn("r", reject_reason()).select("r").collect()]


def test_ligne_web_typee_et_normalisee(spark):
    r = parse_file_lines(spark.createDataFrame([(WEB.format(m="get", s=404, i="w1"),)], "raw string"), "web_access").first()
    assert (r.action, r.status_code, r.outcome, r.latency_ms, r.event_id) == ("GET", 404, "failure", 3.5, "w1")
    assert r.event_time == dt.datetime(2026, 12, 9, 10)


def test_motifs_de_rejet_web(spark):
    ok = WEB.format(m="GET", s=200, i="w1")
    lines = [ok, ok[:70], ok.replace("09/Dec/2026:10:00:00 +0000", "32/Foo/2026:25:61:61 +0000"), ok.replace("192.0.2.1", "-"),
             ok.replace("09/Dec/2026", "09/Dec/2099")]
    assert reasons(spark, parse_file_lines, "web_access", lines) == [None, "malformee", "horodatage_invalide", "champ_manquant", "horodatage_invalide"]


def test_motifs_de_rejet_flux_et_auth(spark):
    assert reasons(spark, parse_file_lines, "network_flows", [FLOW, FLOW[:40], FLOW.replace("2026-12-09T10:00:00.000Z", "hier"), FLOW.replace("192.0.2.1", "")]) \
        == [None, "malformee", "horodatage_invalide", "champ_manquant"]
    assert reasons(spark, parse_json, "auth_events", [AUTH, AUTH[:80], AUTH.replace("FAILURE", "peut-être")]) == [None, "malformee", "valeur_hors_domaine"]


def test_meme_evenement_par_fichier_ou_par_kafka(spark):
    """Les deux canaux doivent produire exactement la même ligne Silver."""
    js = ('{"event_id":"n1","event_time":"2026-12-09T10:00:00.000Z","ingest_time":"2026-12-09T10:00:01.000Z","source_type":"network_flows",'
          '"schema_version":1,"src_ip":"192.0.2.1","src_port":1,"dst_ip":"10.20.1.11","dst_port":443,"protocol":"TCP","bytes":60,"packets":1,'
          '"duration_ms":3,"state":"SF"}')
    a = parse_file_lines(spark.createDataFrame([(FLOW,)], "raw string"), "network_flows").drop("raw").first()
    b = parse_json(spark.createDataFrame([(js,)], "raw string")).drop("raw").first()
    assert a.asDict() == b.asDict()


def test_version_2_du_schema_porte_le_pays(spark):
    r = parse_json(spark.createDataFrame([(AUTH,)], "raw string")).first()
    assert (r.country, r.outcome, r.schema_version) == ("TN", "failure", 2)
    assert F is not None
