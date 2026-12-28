"""Silver -> Gold : volumes, référence du normal, détections, scores de risque."""
from __future__ import annotations

import datetime as dt
import sys
import time
from functools import reduce

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from common.config import HDFS_RAW, detection_rules, table
from common.lake import create_tables, current_snapshot, get_state, read_increment, record_run, set_state
from common.metrics import evaluate, is_auth_failure, is_error, signal_aggs, signals, spread_percentiles, traffic_aggs
from common.session import get_spark

GRACE = dt.timedelta(minutes=2)
WEIGHT = {"critique": 1.6, "elevee": 1.1, "moyenne": .7}


def covered_until(spark: SparkSession, silver: DataFrame) -> dt.datetime:
    """Limite de complétude de la vue batch, alignée sur la minute, qui ne recule jamais.

    Fichiers : la borne annoncée par le dépôt. Flux : la plus lente des trois sources, moins une marge.
    """
    marks = [dt.datetime.fromisoformat(r[0].strip().replace("Z", ""))
             for r in spark.read.text(f"{HDFS_RAW}/complete_until.txt").collect()]
    rows = silver.where("origin = 'kafka'").groupBy("source_type").agg(F.max("event_time")).collect()
    if len(rows) == 3:
        marks.append(min(r[1] for r in rows) - GRACE)
    prev = get_state(spark, "covered_until")
    if prev:
        marks.append(dt.datetime.fromisoformat(prev))
    return max(marks).replace(second=0, microsecond=0)


def compute_baseline(minutes: DataFrame, lo: dt.datetime, hi: dt.datetime) -> DataFrame:
    """Médiane et MAD par service, jour de semaine et heure.

    Les minutes sans trafic comptent pour zéro : les oublier relèverait artificiellement la normale la nuit.
    """
    spark = minutes.sparkSession
    n = int((hi - lo).total_seconds() // 60)
    grid = spark.range(n).select((F.lit(lo).cast("timestamp") + F.make_interval(mins=F.col("id").cast("int"))).alias("minute"))
    grid = grid.crossJoin(F.broadcast(minutes.select("service").distinct()))
    cols = ["events", "errors", "auth_failures", "bytes_out"]
    full = grid.join(minutes.select("minute", "service", *cols), ["minute", "service"], "left").fillna(0, cols)
    long = full.select("service", (F.weekday("minute") + 1).alias("dow"), F.hour("minute").alias("hour"),
                       F.explode(F.array(*[F.struct(F.lit(c).alias("metric"), F.col(c).cast("double").alias("v")) for c in cols]))
                       .alias("m")).select("service", "dow", "hour", "m.*")
    keys = ["service", "dow", "hour", "metric"]
    med = long.groupBy(*keys).agg(F.expr("percentile(v, 0.5)").alias("median"), F.expr("percentile(v, 0.75)").alias("q75"),
                                  F.count("*").alias("minutes"))
    mad = long.join(med, keys).groupBy(*keys, "median", "q75", "minutes").agg(F.expr("percentile(abs(v - median), 0.5)").alias("mad"))
    # Plancher de dispersion : bruit de Poisson pour un comptage, 5 Mo pour un volume. Sans lui, une MAD nulle
    # la nuit ferait de chaque événement isolé une anomalie.
    floor = F.when(F.col("metric") == "bytes_out", F.greatest(F.col("median") * .1, F.lit(5e6))) \
        .otherwise(F.greatest(F.sqrt("median"), F.lit(1.0)))
    # Le troisième quartile rattrape les routines qui occupent moins de la moitié d'un créneau (une sauvegarde de
    # 25 minutes par heure) : leur médiane et leur MAD sont nulles. Une attaque passée, bien plus rare, ne l'atteint pas.
    upper = (F.col("q75") - F.col("median")) / 0.6745
    return mad.select("service", "dow", "hour", "metric", "median", "mad", "q75",
                      F.greatest(F.col("mad") * 1.4826, upper, floor).alias("sigma"), "minutes",
                      F.current_timestamp().alias("computed_at"))


def detect(events: DataFrame, baseline: DataFrame, rules: dict) -> DataFrame:
    """Règles à la minute, identiques au streaming, plus l'attaque lente que seul l'historique révèle."""
    agg = signals(events).groupBy(F.date_trunc("minute", "event_time").alias("window_start"), "rule", "key").agg(*signal_aggs())
    out = evaluate(agg, baseline, rules).drop("last_ingest")
    return out.unionByName(detect_slow(events, rules)).withColumn("day", F.to_date("window_start"))


def detect_slow(events: DataFrame, rules: dict) -> DataFrame:
    r = rules["regles"]["attaque_lente"]
    a = events.where("source_type = 'auth_events'").withColumn("fail", F.when(is_auth_failure(), 1).otherwise(0))
    per_min = a.groupBy("src_ip", "account", F.date_trunc("minute", "event_time").alias("minute")).agg(
        F.count("*").alias("n"), F.sum("fail").alias("f"), F.min("event_time").alias("lo"), F.max("event_time").alias("hi"))
    w = per_min.groupBy("src_ip", "account", F.window("minute", r["fenetre"]).start.alias("window_start")).agg(
        F.sum("n").alias("n"), F.sum("f").alias("f"), F.max("f").alias("peak"), F.min("lo").alias("lo"), F.max("hi").alias("hi"))
    w = w.where((F.col("f") >= r["min_echecs"]) & (F.col("f") / F.col("n") >= r["min_taux_echec"])
                & (F.col("peak") < rules["regles"]["force_brute"]["min_echecs"]))
    key, null = F.concat_ws("|", "src_ip", "account"), F.lit(None).cast("double")
    return w.select(F.sha1(F.concat_ws("|", F.lit("attaque_lente"), key, F.date_format("window_start", "yyyyMMddHHmm"))).alias("alert_id"),
                    "window_start", F.lit("attaque_lente").alias("rule"), key.alias("key"), F.lit(r["gravite"]).alias("severity"),
                    F.col("src_ip").alias("source"), F.col("account").alias("target"), F.lit("authentification").alias("service"),
                    F.col("f").cast("double").alias("observed"), F.lit(float(r["min_echecs"])).alias("threshold"),
                    null.alias("expected"), null.alias("deviation"), F.col("n").alias("events"),
                    F.round(F.col("f") / F.col("n"), 4).alias("error_rate"), F.col("lo").alias("first_event"),
                    F.col("hi").alias("last_event"))


def attack_summary(det: DataFrame, gap_minutes: int = 10) -> DataFrame:
    """Regroupe les fenêtres d'alerte successives d'une même clé en une attaque."""
    w = Window.partitionBy("rule", "key").orderBy("window_start")
    prev = F.lag("last_event").over(w)
    d = det.withColumn("_new", F.when(prev.isNull() | (F.col("first_event") > prev + F.make_interval(mins=F.lit(gap_minutes))), 1)
                       .otherwise(0)).withColumn("_s", F.sum("_new").over(w))
    g = d.groupBy("rule", "key", "_s").agg(
        F.first("severity").alias("severity"), F.max("source").alias("source"), F.max("target").alias("target"),
        F.max("service").alias("service"), F.min("first_event").alias("started_at"), F.max("last_event").alias("ended_at"),
        F.count("*").alias("windows"), F.max("observed").alias("peak"), F.sum("events").alias("events"))
    return g.select(F.sha1(F.concat_ws("|", "rule", "key", F.col("started_at").cast("string"))).alias("attack_key"), "rule",
                    "severity", "source", "target", "service", "started_at", "ended_at",
                    F.ceil((F.col("ended_at").cast("double") - F.col("started_at").cast("double")) / 60).cast("int").alias("duration_min"),
                    "windows", "peak", "events")


def risk_tables(events: DataFrame, det: DataFrame, assets: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    day = F.to_date("event_time").alias("day")
    weight = F.create_map(*[x for k, v in WEIGHT.items() for x in (F.lit(k), F.lit(v))])[F.col("severity")]
    direct = det.where(~F.col("rule").isin("credential_stuffing", "ecart_normale")).select(
        "day", F.col("source").alias("src_ip"), "rule", weight.alias("w"), "window_start")
    # Une attaque distribuée vise un service : on l'impute aux adresses en échec pendant ces minutes-là.
    stuffing = det.where("rule = 'credential_stuffing'").select("window_start", weight.alias("w"))
    spread = (events.where(is_auth_failure()).withColumn("window_start", F.date_trunc("minute", "event_time"))
              .join(F.broadcast(stuffing), "window_start").select(day, "src_ip", F.lit("credential_stuffing").alias("rule"), "w", "window_start"))
    hits = direct.unionByName(spread).distinct().groupBy("day", "src_ip").agg(
        F.count("*").alias("alert_windows"), F.concat_ws(", ", F.sort_array(F.collect_set("rule"))).alias("techniques"),
        F.max("w").alias("w"))
    src = events.groupBy(day, "src_ip").agg(
        F.count("*").alias("events"), F.sum(F.when(is_error(), 1).otherwise(0)).alias("failures"),
        F.countDistinct("account").alias("accounts"), F.max(F.coalesce("threat_score", F.lit(0))).alias("threat_score"))
    raw = (F.coalesce("w", F.lit(0.0)) * F.log1p(F.coalesce("alert_windows", F.lit(0)))
           + F.col("threat_score") / 75 + F.col("failures") / F.col("events") * F.least(F.col("failures") / 100, F.lit(.5)))
    # Score borné entre 0 et 100, à rendements décroissants : la durée d'une attaque compte moins que son existence.
    source_risk = (src.join(hits, ["day", "src_ip"], "left")
                   .where("alert_windows IS NOT NULL OR threat_score > 0 OR failures >= 5")
                   .select("day", "src_ip", "events", "failures", "accounts", F.coalesce("alert_windows", F.lit(0)).cast("bigint").alias("alert_windows"),
                           "techniques", "threat_score", F.round(100 * (1 - F.exp(-raw / 3)), 1).alias("score")))
    auth = events.where("source_type = 'auth_events' AND account IS NOT NULL")
    fail = F.col("outcome") == "failure"
    account_risk = (auth.groupBy(day, "account").agg(
        F.max("account_role").alias("role"), F.sum(F.when(fail, 1).otherwise(0)).alias("failures"),
        F.countDistinct(F.when(fail, F.col("src_ip"))).alias("sources"), F.sum(F.when(~fail, 1).otherwise(0)).alias("successes"))
        .where("failures >= 5").withColumn("_r", F.col("failures") / 40 + F.when(F.col("role").isin("admin", "agent"), .5).otherwise(0))
        .withColumn("score", F.round(100 * (1 - F.exp(-F.col("_r"))), 1)).drop("_r"))
    hostile = F.broadcast(hits.select("day", F.col("src_ip").alias("h_ip")))
    e = events.where("asset_id IS NOT NULL").withColumn("day", F.to_date("event_time"))
    e = e.join(hostile, (e.day == hostile.day) & (e.src_ip == hostile.h_ip), "left").drop(hostile.day)
    exposure = (e.groupBy("day", "asset_id").agg(F.count("*").alias("events"), F.count("h_ip").alias("hostile_events"),
                                                 F.countDistinct("h_ip").alias("hostile_sources"))
                .join(F.broadcast(assets.select("asset_id", "service", "criticality")), "asset_id")
                .withColumn("score", F.round(100 * (1 - F.exp(-F.col("criticality") * F.log1p("hostile_events") / 15)), 1)))
    return source_risk, account_risk, exposure.select("day", "asset_id", "service", "criticality", "events", "hostile_events",
                                                      "hostile_sources", "score")


def replace_days(df: DataFrame, name: str, column: str, days: list[dt.date]) -> None:
    """Remplace atomiquement les jours recalculés, y compris ceux qui n'ont plus aucune ligne."""
    target = table("gold", name)
    cols = df.sparkSession.table(target).columns
    if column == "day":
        scope = F.col("day").isin(days)
    else:   # bornes de jour explicites : Iceberg sait les aligner sur ses partitions days(...)
        scope = reduce(lambda a, b: a | b, [(F.col(column) >= F.lit(dt.datetime.combine(d, dt.time())))
                                            & (F.col(column) < F.lit(dt.datetime.combine(d + dt.timedelta(days=1), dt.time())))
                                            for d in days])
    df.select(*cols).writeTo(target).overwrite(scope)


def main(batch_id: str, full: bool = False) -> None:
    spark, t0 = get_spark("batch-gold"), time.time()
    create_tables(spark)
    name = table("silver", "security_events")
    snap = current_snapshot(spark, name)
    silver = spark.read.format("iceberg").option("snapshot-id", str(snap)).load(name)
    cu, prev = covered_until(spark, silver), get_state(spark, "covered_until")
    inc = read_increment(spark, name, None if full else get_state(spark, "gold_from_silver"), snap)
    days = set() if inc is None else {r[0] for r in inc.select(F.to_date("event_time")).distinct().collect()}
    if prev:   # minutes déjà dans Silver mais au-delà de l'ancienne limite
        d = dt.datetime.fromisoformat(prev).date()
        while d <= cu.date():
            days.add(d)
            d += dt.timedelta(days=1)
    days = sorted(d for d in days if d <= cu.date())
    lo, hi = dt.datetime.combine(days[0], dt.time()), dt.datetime.combine(days[-1], dt.time()) + dt.timedelta(days=1)
    ev = silver.where((F.col("event_time") >= F.lit(lo)) & (F.col("event_time") < F.lit(min(hi, cu)))
                      & F.to_date("event_time").isin(days)).persist(StorageLevel.MEMORY_AND_DISK)
    svc = ev.where("service IS NOT NULL")
    replace_days(spread_percentiles(svc.groupBy(F.date_trunc("minute", "event_time").alias("minute"), "service").agg(*traffic_aggs())),
                 "traffic_minute", "minute", days)
    replace_days(spread_percentiles(svc.groupBy(F.date_trunc("hour", "event_time").alias("hour"), "service").agg(*traffic_aggs())),
                 "traffic_hourly", "hour", days)
    minutes = spark.table(table("gold", "traffic_minute"))
    first = minutes.agg(F.date_trunc("day", F.min("minute"))).first()[0]
    compute_baseline(minutes, first, cu).coalesce(1).writeTo(table("gold", "activity_baseline")).overwrite(F.lit(True))
    baseline = spark.table(table("gold", "activity_baseline"))
    replace_days(detect(ev, baseline, detection_rules()).coalesce(4), "detections", "day", days)
    det = spark.table(table("gold", "detections"))
    attack_summary(det).coalesce(1).writeTo(table("gold", "attack_summary")).overwrite(F.lit(True))
    risk = risk_tables(ev, det.where(F.col("day").isin(days)).cache(), spark.table(table("silver", "dim_assets")))
    for df, t in zip(risk, ("source_risk_daily", "account_risk_daily", "asset_exposure_daily")):
        replace_days(df.coalesce(4), t, "day", days)
    set_state(spark, gold_from_silver=snap, covered_until=cu.isoformat(), gold_days=",".join(map(str, days)))
    record_run(spark, batch_id, "gold", time.time() - t0, {
        "jours_recalcules": len(days), "covered_until": cu.isoformat(), "fenetres_detectees": det.count(),
        "attaques": spark.table(table("gold", "attack_summary")).count(), "lignes_minute": minutes.count()})


if __name__ == "__main__":
    main(sys.argv[1], "--full" in sys.argv)
