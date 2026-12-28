"""Gold -> Cassandra, puis publication de covered_until, toujours en dernier."""
from __future__ import annotations

import datetime as dt
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from pyspark.sql import DataFrame, functions as F

from common.cassandra_io import connect, save
from common.config import table
from common.lake import get_state, record_run
from common.session import get_spark

UTC = dt.timezone.utc


def ranking(df: DataFrame, kind: str, period: str, entity: str, details: list[str], n: int = 50) -> DataFrame:
    top = df.orderBy(F.desc("score"), F.desc(details[0]), entity).limit(n)
    rows = [(kind, period, i + 1, str(r[entity]), float(r["score"]), {d: str(r[d]) for d in details if r[d] is not None})
            for i, r in enumerate(top.collect())]
    # Les rangs non utilisés sont vidés explicitement : un classement plus court doit effacer l'ancien.
    rows += [(kind, period, i, "", 0.0, {}) for i in range(len(rows) + 1, n + 1)]
    return df.sparkSession.createDataFrame(rows, "kind string, period string, rank int, entity string, score double, "
                                                 "detail map<string,string>").coalesce(1)


def main(batch_id: str, full: bool = False) -> None:
    spark, t0 = get_spark("batch-publish"), time.time()
    gold = lambda n: spark.table(table("gold", n))  # noqa: E731
    cu = dt.datetime.fromisoformat(get_state(spark, "covered_until"))
    days = [dt.date.fromisoformat(d) for d in get_state(spark, "gold_days").split(",")]
    minute, hourly = gold("traffic_minute"), gold("traffic_hourly")
    session = connect()
    first_time = session.execute("SELECT covered_until FROM serving_state WHERE name='traffic'").one() is None
    if not (full or first_time):
        minute = minute.where(F.to_date("minute").isin(days))
        hourly = hourly.where(F.to_date("hour").isin(days))
    last = cu.date()
    since = {"7j": last - dt.timedelta(days=6), "30j": last - dt.timedelta(days=29), "tout": dt.date(2000, 1, 1)}
    jobs = [
        (minute.withColumn("day", F.to_date("minute")), "batch_traffic_minute"),
        (hourly.withColumn("month", F.date_format("hour", "yyyy-MM")), "batch_traffic_hourly"),
        (gold("activity_baseline").select("service", "dow", "hour", "metric", "median", "mad", "sigma"), "baseline_by_service"),
        (gold("attack_summary").withColumn("month", F.date_format("started_at", "yyyy-MM")), "batch_attacks"),
    ]
    for period, start in since.items():
        cond = F.col("day") >= F.lit(start)
        src = (gold("source_risk_daily").where(cond).groupBy("src_ip").agg(
            F.max("score").alias("score"), F.sum("alert_windows").alias("fenetres"), F.sum("failures").alias("echecs"),
            F.max("techniques").alias("techniques"), F.max("threat_score").alias("renseignement"), F.max("day").alias("dernier_jour"))
            .where("fenetres > 0"))
        acc = gold("account_risk_daily").where(cond).groupBy("account").agg(
            F.max("score").alias("score"), F.sum("failures").alias("echecs"), F.max("sources").alias("sources"),
            F.max("role").alias("role"), F.max("day").alias("dernier_jour"))
        ast = gold("asset_exposure_daily").where(cond).groupBy("asset_id").agg(
            F.round(F.avg("score"), 1).alias("score"), F.sum("hostile_events").alias("evenements_hostiles"),
            F.max("criticality").alias("criticite"), F.max("service").alias("service"))
        jobs += [(ranking(src, "source", period, "src_ip", ["fenetres", "echecs", "techniques", "renseignement", "dernier_jour"]), "risk_ranking"),
                 (ranking(acc, "compte", period, "account", ["echecs", "sources", "role", "dernier_jour"]), "risk_ranking"),
                 (ranking(ast, "actif", period, "asset_id", ["evenements_hostiles", "criticite", "service"]), "risk_ranking")]
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda j: save(*j), jobs))
    # Tout est écrit : la frontière peut avancer. Avant cette ligne, l'API lit encore l'ancienne limite.
    session.execute("INSERT INTO serving_state (name, covered_until, batch_id, published_at, detail) VALUES (%s,%s,%s,%s,%s)",
                    ("traffic", cu.replace(tzinfo=UTC), batch_id, dt.datetime.now(UTC),
                     {"jours_recalcules": str(len(days)), "duree_s": str(round(time.time() - t0, 1))}))
    session.cluster.shutdown()
    record_run(spark, batch_id, "publish", time.time() - t0, {"covered_until": cu.isoformat()})


if __name__ == "__main__":
    main(sys.argv[1], "--full" in sys.argv)
