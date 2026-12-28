"""Évaluation de la détection contre la vérité terrain, et comparaison des règles à un modèle supervisé.

Seul ce module lit la vérité terrain. Le modèle n'en voit que la période d'apprentissage.
"""
from __future__ import annotations

import datetime as dt
import json
import sys

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import Column, DataFrame, functions as F

from batch.gold import compute_baseline, detect
from common.config import APP, detection_rules, table
from common.metrics import INJECTION_RE, is_auth_failure, is_outbound
from common.session import get_spark, log, write_evidence

sys.path.insert(0, str(APP))
TRAIN_DAYS = 42
RULE_OF = {"force_brute": "force_brute", "credential_stuffing": "credential_stuffing", "scan_ports": "scan_ports",
           "balayage_web": "balayage_web", "exfiltration": "exfiltration", "attaque_lente": "attaque_lente"}
FEATURES = ["n", "echecs", "comptes", "taux_echec", "ports", "refus", "cibles", "erreurs4xx", "injections", "octets_sortants", "echecs_service", "echecs_6h"]


def vector_to_array(name: str) -> Column:
    """Équivalent de pyspark.ml.functions.vector_to_array, dont l'import exige pandas."""
    from pyspark import SparkContext
    return Column(SparkContext._active_spark_context._jvm.org.apache.spark.ml.functions.vector_to_array(F.col(name)._jc, "float64"))


def prf(tp: int, fp: int, fn: int) -> dict:
    p, r = tp / (tp + fp) if tp + fp else 0.0, tp / (tp + fn) if tp + fn else 0.0
    return {"vp": tp, "fp": fp, "fn": fn, "precision": round(p, 4), "rappel": round(r, 4), "f1": round(2 * p * r / (p + r), 4) if p + r else 0.0}


def matches(det: dict, a: dict) -> bool:
    """Une fenêtre d'alerte est juste si la règle, la source ou la cible, et l'instant correspondent à une attaque."""
    span = 6 * 3600 if det["rule"] == "attaque_lente" else 60
    s = det["window_start"].timestamp() * 1000
    if s + span * 1000 < a["start_ms"] or s > a["end_ms"]:
        return False
    if det["rule"] == "ecart_normale":     # constat global : juste si une attaque visait ce service à ce moment
        return a["scenario"] in ("credential_stuffing", "force_brute", "scan_ports", "balayage_web", "exfiltration")
    if det["rule"] == "credential_stuffing":
        return a["scenario"] == "credential_stuffing"
    if det["rule"] in ("force_brute", "attaque_lente") and a["scenario"] in ("force_brute", "attaque_lente"):
        return det["key"] == f"{a['src_ips'][0]}|{a['target']}"
    if RULE_OF.get(a["scenario"]) != det["rule"]:
        return False
    if a["scenario"] == "exfiltration":
        return det["key"] == f"{a['target']}|{a['params']['dst_ip']}"
    return det["source"] in a["src_ips"]


def incident_report(dets: list[dict], attacks: list[dict]) -> dict:
    per, delays = {}, {}
    for sc in RULE_OF:
        mine, found = [a for a in attacks if a["scenario"] == sc], 0
        for a in mine:
            hits = [d for d in dets if matches(d, a) and d["rule"] != "ecart_normale"]
            if hits:
                found += 1
                # Part de l'attaque écoulée avant la première fenêtre signalée. Ce n'est pas un délai d'alerte : il se mesure en direct (bench/latency.py).
                delays.setdefault(sc, []).append(max(0, (min(d["first_event"] for d in hits).timestamp() * 1000 - a["start_ms"]) / 1000))
        ws = [d for d in dets if d["rule"] == sc]
        ok = sum(any(matches(d, a) for a in attacks) for d in ws)
        p, r = ok / len(ws) if ws else 0.0, found / len(mine) if mine else 0.0
        missed = [{"id": a["attack_id"], "debit_par_minute": a["rate_per_min"], "evenements": a["events"]} for a in mine
                  if not any(matches(d, a) and d["rule"] != "ecart_normale" for d in dets)]
        per[sc] = {"attaques": len(mine), "detectees": found, "rappel": round(r, 3), "fenetres": len(ws), "fenetres_justes": ok,
                   "precision": round(p, 3), "f1": round(2 * p * r / (p + r), 3) if p + r else 0.0,
                   "avant_premiere_fenetre_s": round(sorted(delays[sc])[len(delays[sc]) // 2], 1) if delays.get(sc) else None, "manquees": missed}
    ws = [d for d in dets if d["rule"] == "ecart_normale"]
    per["ecart_normale"] = {"fenetres": len(ws), "fenetres_justes": sum(any(matches(d, a) for a in attacks) for d in ws)}
    tot, ok = sum(v["fenetres"] for v in per.values()), sum(v["fenetres_justes"] for v in per.values())
    det_n = sum(v.get("detectees", 0) for v in per.values())
    p, r = ok / tot, det_n / len(attacks)
    return {"par_scenario": per, "global": {"attaques": len(attacks), "detectees": det_n, "rappel": round(r, 3), "precision_fenetres": round(p, 3),
                                            "f1": round(2 * p * r / (p + r), 3), "fausses_fenetres": tot - ok}}


def legit_peaks(spark, minutes: DataFrame, baseline: DataFrame, dets: list[dict], attacks: list[dict], days: list[dt.date]) -> dict:
    """Fausses alertes pendant les campagnes : seuil de volume seul, contre notre règle qui regarde aussi les erreurs."""
    from generator.model import campaigns
    spans = [(dt.datetime.combine(d, dt.time()) + dt.timedelta(minutes=s), n) for d in days for s, n, _ in campaigns(d)]
    b = baseline.where("metric='events'").select("service", "dow", "hour", "median", "sigma")
    z = (minutes.withColumn("dow", F.weekday("minute") + 1).withColumn("hour", F.hour("minute")).join(F.broadcast(b), ["service", "dow", "hour"])
         .where((F.col("events") - F.col("median")) / F.col("sigma") >= 6))
    inside = lambda t: any(s <= t < s + dt.timedelta(minutes=n) for s, n in spans)  # noqa: E731
    clean = lambda t: not any(a["start_ms"] <= t.timestamp() * 1000 + 60000 and t.timestamp() * 1000 <= a["end_ms"] for a in attacks)  # noqa: E731
    naive = {r[0] for r in z.select("minute").distinct().collect()}
    ours = {d["window_start"] for d in dets if d["rule"] != "attaque_lente"}
    return {"campagnes": len(spans), "minutes_de_campagne": sum(n for _, n in spans),
            "minutes_en_fausse_alerte_volume_seul": sum(inside(t) and clean(t) for t in naive),
            "minutes_en_fausse_alerte_nos_regles": sum(inside(t) and clean(t) for t in ours)}


def features(ev: DataFrame) -> DataFrame:
    win = F.window("event_time", "5 minutes").start.alias("w")
    one = lambda c: F.sum(F.when(c, 1.0).otherwise(0.0))  # noqa: E731
    web = F.col("source_type") == "web_access"
    f = ev.groupBy(win, "src_ip").agg(
        F.count("*").cast("double").alias("n"), one(is_auth_failure()).alias("echecs"),
        F.approx_count_distinct(F.when(is_auth_failure(), F.col("account"))).cast("double").alias("comptes"),
        F.approx_count_distinct(F.when(F.col("outcome").isin("REJ", "S0"), F.concat_ws(":", "dst_ip", "dst_port"))).cast("double").alias("ports"),
        one(F.col("outcome").isin("REJ", "S0")).alias("refus"), F.approx_count_distinct(F.when(web, F.col("target"))).cast("double").alias("cibles"),
        one(web & F.col("status_code").between(400, 499)).alias("erreurs4xx"), one(web & F.col("target").rlike(INJECTION_RE)).alias("injections"),
        F.sum(F.when(is_outbound(), F.col("bytes") / 1e6).otherwise(0.0)).alias("octets_sortants"))
    svc = ev.where(is_auth_failure()).groupBy(win).agg(F.count("*").cast("double").alias("echecs_service"))
    f = f.join(F.broadcast(svc), "w", "left").withColumn("taux_echec", F.col("echecs") / F.col("n"))
    from pyspark.sql import Window
    six = Window.partitionBy("src_ip").orderBy(F.col("w").cast("long")).rangeBetween(-6 * 3600, 0)   # passé uniquement
    return f.withColumn("echecs_6h", F.sum("echecs").over(six)).fillna(0.0)


def main() -> None:
    spark = get_spark("evaluation")
    truth = APP / "data/ground_truth"
    attacks = [json.loads(l) for l in open(truth / "attacks.jsonl")]
    man = json.loads((truth / "manifest.json").read_text())
    start, end = (dt.datetime.fromisoformat(man[k][:19]) for k in ("start", "end"))
    split = start + dt.timedelta(days=TRAIN_DAYS)
    silver = spark.table(table("silver", "security_events")).where("origin='fichier'")
    minutes = spark.table(table("gold", "traffic_minute")).where(F.col("minute") < F.lit(end))
    rules, days = detection_rules(), [start.date() + dt.timedelta(days=i) for i in range((end - start).days + 1)]
    out = {"decoupage": {"debut": str(start), "separation": str(split), "fin": str(end)}}

    full_base = compute_baseline(minutes, start, end).cache()
    dets = [r.asDict() for r in detect(silver, full_base, rules).collect()]
    out["regles_historique_complet"] = incident_report(dets, attacks)
    out["pics_legitimes"] = legit_peaks(spark, minutes, full_base, dets, attacks, days)
    fp = [d for d in dets if d["rule"] != "ecart_normale" and not any(matches(d, a) for a in attacks)]
    src = {}
    for d in fp:
        src[f"{d['rule']} / {d['source']}"] = src.get(f"{d['rule']} / {d['source']}", 0) + 1
    out["origine_fausses_alertes"] = dict(sorted(src.items(), key=lambda x: -x[1])[:10])
    log("regles", **out["regles_historique_complet"]["global"], pics=out["pics_legitimes"])

    # Période de test : la référence ne connaît que l'apprentissage.
    train_base = compute_baseline(minutes.where(F.col("minute") < F.lit(split)), start, split).cache()
    test_ev = silver.where(F.col("event_time") >= F.lit(split))
    det_df = detect(test_ev, train_base, rules).cache()
    test_attacks = [a for a in attacks if a["start_ms"] >= split.replace(tzinfo=dt.timezone.utc).timestamp() * 1000]
    out["regles_periode_test"] = incident_report([r.asDict() for r in det_df.collect()], test_attacks)

    lines = (truth / "events.csv").read_text().splitlines()[1:]
    labels = spark.createDataFrame([tuple(l.split(",")[:3:2]) for l in lines], "event_id string, scenario string")
    lab = (silver.join(F.broadcast(labels), "event_id").groupBy(F.window("event_time", "5 minutes").start.alias("w"), "src_ip")
           .agg(F.first("scenario").alias("scenario")))
    data = features(silver).join(F.broadcast(lab), ["w", "src_ip"], "left").withColumn("label", F.col("scenario").isNotNull().cast("double"))
    data = data.persist(StorageLevel.MEMORY_AND_DISK)
    valid_from = split - dt.timedelta(days=9)
    fit = data.where(F.col("w") < F.lit(valid_from))
    pos = fit.where("label=1").count()
    neg_all = fit.count() - pos
    keep = min(1.0, 40 * pos / neg_all)      # sous-échantillonnage des négatifs, compensé par des poids
    fit = fit.where((F.col("label") == 1) | (F.rand(7) < keep)).withColumn("poids", F.when(F.col("label") == 1, F.lit(5.0)).otherwise(1.0))
    model = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"),
                             GBTClassifier(featuresCol="features", labelCol="label", weightCol="poids", maxIter=40, maxDepth=5, seed=7)]).fit(fit)
    score = lambda df: model.transform(df).withColumn("p", vector_to_array("probability")[1])  # noqa: E731
    val = score(data.where((F.col("w") >= F.lit(valid_from)) & (F.col("w") < F.lit(split)))).select("p", "label").cache()
    grid = [i / 100 for i in range(5, 100, 5)] + [.97, .98, .99]
    agg = val.agg(*[F.sum(F.when((F.col("p") >= t) & (F.col("label") == l), 1).otherwise(0)).alias(f"g{i}_{l}") for i, t in enumerate(grid) for l in (0, 1)],
                  F.sum("label").alias("pos")).first()
    f1s = [(prf(agg[f"g{i}_1"], agg[f"g{i}_0"], int(agg["pos"]) - agg[f"g{i}_1"])["f1"], t) for i, t in enumerate(grid)]
    thr = max(f1s)[1]                        # seuil choisi sur la validation, jamais sur le test
    test = score(data.where(F.col("w") >= F.lit(split))).cache()

    fails = test_ev.where(is_auth_failure()).select(F.date_trunc("minute", "event_time").alias("m"), "src_ip")
    w5 = lambda c: F.window(c, "5 minutes").start.alias("w")  # noqa: E731
    direct = det_df.where("rule IN ('force_brute','scan_ports','balayage_web')").select(w5("window_start"), F.col("source").alias("src_ip"))
    exfil = det_df.where("rule='exfiltration'").select(w5("window_start"), F.col("source").alias("src_ip"))
    stuff = det_df.where("rule='credential_stuffing'").select("window_start").join(fails, F.col("window_start") == F.col("m")).select(w5("m"), "src_ip")
    slow = (det_df.where("rule='attaque_lente'").select(F.col("window_start").alias("s"), F.col("source").alias("src_ip"))
            .join(test_ev.where(is_auth_failure()).select("event_time", F.col("src_ip").alias("ip2")),
                  (F.col("src_ip") == F.col("ip2")) & F.col("event_time").between(F.col("s"), F.col("s") + F.expr("INTERVAL 6 HOURS")))
            .select(w5("event_time"), "src_ip"))
    flagged = direct.unionByName(exfil).unionByName(stuff).unionByName(slow).distinct().withColumn("regle", F.lit(1))
    cmp = test.join(flagged, ["w", "src_ip"], "left").withColumn("r", F.coalesce("regle", F.lit(0)) == 1).withColumn("m", F.col("p") >= thr).cache()

    def confusion(col: str) -> dict:
        r = cmp.agg(F.sum((F.col(col) & (F.col("label") == 1)).cast("int")), F.sum((F.col(col) & (F.col("label") == 0)).cast("int")),
                    F.sum((~F.col(col) & (F.col("label") == 1)).cast("int"))).first()
        return prf(*r)
    recall = {r["scenario"]: {"unites": r["n"], "regles": round(r["r"], 3), "modele": round(r["m"], 3)} for r in
              cmp.where("label=1").groupBy("scenario").agg(F.count("*").alias("n"), F.avg(F.col("r").cast("double")).alias("r"), F.avg(F.col("m").cast("double")).alias("m")).collect()}
    ev = BinaryClassificationEvaluator(rawPredictionCol="rawPrediction", labelCol="label", metricName="areaUnderPR")
    n_test, n_pos = cmp.count(), cmp.where("label=1").count()
    out["modele"] = {"algorithme": "GBTClassifier (Spark MLlib), 40 arbres, profondeur 5", "unite": "adresse source x fenêtre de 5 minutes",
                     "apprentissage": {"positifs": pos, "negatifs_total": neg_all, "taux_negatifs_gardes": round(keep, 4)}, "seuil_validation": thr,
                     "test": {"unites": n_test, "positives": n_pos, "prevalence": round(n_pos / n_test, 6)}, "aire_precision_rappel": round(ev.evaluate(test), 4),
                     "modele": confusion("m"), "regles": confusion("r"), "rappel_par_scenario": recall,
                     "importance": dict(sorted(((f, round(float(v), 4)) for f, v in zip(FEATURES, model.stages[-1].featureImportances)), key=lambda x: -x[1]))}
    either = cmp.withColumn("u", F.col("r") | F.col("m"))
    r = either.agg(F.sum((F.col("u") & (F.col("label") == 1)).cast("int")), F.sum((F.col("u") & (F.col("label") == 0)).cast("int")), F.sum((~F.col("u") & (F.col("label") == 1)).cast("int"))).first()
    out["modele"]["regles_ou_modele"] = prf(*r)
    curve = cmp.agg(*[F.sum(F.when((F.col("p") >= t) & (F.col("label") == l), 1).otherwise(0)).alias(f"g{i}_{l}") for i, t in enumerate(grid) for l in (0, 1)]).first()
    out["modele"]["courbe"] = [{"seuil": t, **prf(curve[f"g{i}_1"], curve[f"g{i}_0"], n_pos - curve[f"g{i}_1"])} for i, t in enumerate(grid)]
    model.write().overwrite().save("hdfs://namenode:9000/sentinel/models/gbt")
    write_evidence("detection/evaluation.json", out)
    log("modele", **{k: out["modele"][k] for k in ("modele", "regles", "regles_ou_modele", "aire_precision_rappel", "seuil_validation")})


if __name__ == "__main__":
    main()
