"""État des tables après les batches : lignes par couche, durées, contrôles qualité. Écrit evidence/donnees/couches.json."""
from common.session import get_spark, write_evidence

s = get_spark("collecte")
n = lambda t, w="1=1": s.sql(f"SELECT count(*) FROM lake.{t} WHERE {w}").first()[0]  # noqa: E731
out = {"bronze": {t: {"fichier": n(f"bronze.{t}", "origin='fichier'"), "kafka": n(f"bronze.{t}", "origin='kafka'")} for t in ("web_access", "auth_events", "network_flows")},
       "silver": {"security_events": n("silver.security_events"), "quarantine": n("silver.quarantine"),
                  "motifs": {r[0]: r[1] for r in s.sql("SELECT reason, count(*) FROM lake.silver.quarantine GROUP BY 1").collect()}},
       "gold": {t: n(f"gold.{t}") for t in ("traffic_minute", "traffic_hourly", "activity_baseline", "detections", "attack_summary", "source_risk_daily", "account_risk_daily", "asset_exposure_daily")}}
runs = s.sql("SELECT * FROM lake.ops.batch_runs ORDER BY 1").collect()
out["executions"] = [{k: (v if isinstance(v, (int, float, dict)) else str(v)) for k, v in r.asDict(recursive=True).items()} for r in runs]
q = s.sql("""SELECT layer, rule, dimension, table_name, observed, threshold, passed, critical, run_at, batch_id FROM (SELECT *, row_number() OVER (PARTITION BY layer, rule ORDER BY run_at DESC) r
    FROM lake.ops.quality_results WHERE batch_id NOT LIKE 'test%') WHERE r = 1 ORDER BY layer, rule""").collect()
out["qualite"] = [{k: (str(v) if k == "run_at" else v) for k, v in r.asDict().items()} for r in q]
write_evidence("donnees/couches.json", out)
print("couches", out["silver"], out["gold"], len(out["qualite"]), "contrôles")
