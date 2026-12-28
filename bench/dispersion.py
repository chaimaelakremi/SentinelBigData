"""Effet du troisième quartile dans la dispersion (décision D-14).

Rejoue les règles fondées sur la normale, sur tout l'historique, avec deux dispersions : MAD et plancher seuls
(première version), puis MAD, troisième quartile et plancher (version retenue). La vérité terrain n'est pas lue.
Écrit evidence/detection/dispersion.json.
"""
import datetime as dt

from pyspark.sql import functions as F

from batch.gold import attack_summary
from common.config import detection_rules, table
from common.lake import get_state
from common.metrics import BASELINE_METRIC, evaluate, signal_aggs, signals
from common.session import get_spark, write_evidence

s = get_spark("dispersion")
cu = dt.datetime.fromisoformat(get_state(s, "covered_until"))
events = s.table(table("silver", "security_events")).where(F.col("event_time") < F.lit(cu))
agg = (signals(events).where(F.col("rule").isin(*BASELINE_METRIC))
       .groupBy(F.date_trunc("minute", "event_time").alias("window_start"), "rule", "key").agg(*signal_aggs())).cache()
base = s.table(table("gold", "activity_baseline"))
floor = F.when(F.col("metric") == "bytes_out", F.greatest(F.col("median") * .1, F.lit(5e6))) \
    .otherwise(F.greatest(F.sqrt("median"), F.lit(1.0)))
out = {"covered_until": cu.isoformat()}
for name, b in (("sans_troisieme_quartile", base.withColumn("sigma", F.greatest(F.col("mad") * 1.4826, floor))),
                ("version_retenue", base)):
    det = evaluate(agg, b, detection_rules()).withColumn("day", F.to_date("window_start")).cache()
    att = attack_summary(det).cache()
    out[name] = {
        "fenetres": {r[0]: r[1] for r in det.groupBy("rule").count().orderBy("rule").collect()},
        "attaques": {r[0]: r[1] for r in att.groupBy("rule").count().orderBy("rule").collect()},
        "exfiltrations_par_source": {r[0]: r[1] for r in att.where("rule = 'exfiltration'").groupBy("source").count()
                                     .orderBy(F.desc("count"), "source").collect()}}
a, b = (out[k]["attaques"].get("exfiltration", 0) for k in ("sans_troisieme_quartile", "version_retenue"))
out["exfiltrations_supprimees"] = a - b
write_evidence("detection/dispersion.json", out)
print("dispersion", out)
