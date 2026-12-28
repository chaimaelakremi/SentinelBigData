"""Couche speed : agrégats à la minute et détection, de Kafka vers Cassandra.

Au moins une fois côté livraison, sans effet de bord côté résultat : chaque écriture remplace une valeur absolue
sous une clé déterministe. Les doublons du producteur sont éliminés par event_id dans la limite du watermark.
"""
from __future__ import annotations

import datetime as dt
import os
import time

from pyspark.sql import DataFrame, SparkSession, functions as F

from common.cassandra_io import connect, save
from common.config import HDFS_CHECKPOINTS, KAFKA, SUFFIX, TOPIC_PREFIX, TOPICS, detection_rules, table
from common.metrics import evaluate, signal_aggs, signals, spread_percentiles, traffic_aggs
from common.parsing import add_flow_service, parse_json, reject_reason
from common.session import get_spark, log
from streaming.health import HealthReporter

WATERMARK = os.environ.get("SPEED_WATERMARK", "10 minutes")
AGG_TRIGGER = os.environ.get("AGG_TRIGGER", "5 seconds")
DETECT_TRIGGER = os.environ.get("DETECT_TRIGGER", "2 seconds")
BASELINE_TTL_S = int(os.environ.get("BASELINE_TTL_S", "300"))
MAX_OFFSETS = os.environ.get("SPEED_MAX_OFFSETS", "60000")

ALERT_COLS = ["rule", "key", "severity", "source", "target", "service", "observed", "threshold", "expected", "deviation",
              "events", "error_rate", "first_event", "last_event"]


class Baseline:
    """Référence du normal produite par le batch, rechargée périodiquement sans redémarrer le job."""

    def __init__(self, spark: SparkSession):
        self.spark, self.df, self.at = spark, None, 0.0

    def get(self) -> DataFrame:
        if self.df is None or time.time() - self.at > BASELINE_TTL_S:
            name = table("gold", "activity_baseline")
            try:
                self.spark.sql(f"REFRESH TABLE {name}")
                fresh = self.spark.table(name).cache()
                n = fresh.count()
                old, self.df, self.at = self.df, fresh, time.time()
                if old is not None and not old.sameSemantics(fresh):
                    old.unpersist()
                log("reference_chargee", lignes=n)
            except Exception as e:  # noqa: BLE001 - on garde l'ancienne référence si Gold est indisponible
                if self.df is None:
                    raise
                self.at = time.time()
                log("reference_inchangee", erreur=str(e)[:200])
        return self.df


def read_events(spark: SparkSession, assets: DataFrame) -> DataFrame:
    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", ",".join(TOPIC_PREFIX + t for t in TOPICS.values()))
           .option("startingOffsets", os.environ.get("SPEED_START", "earliest")).option("maxOffsetsPerTrigger", MAX_OFFSETS)
           .load().select(F.col("value").cast("string").alias("raw")))
    ev = parse_json(src).where(reject_reason().isNull())
    ev = ev.withWatermark("event_time", WATERMARK).dropDuplicatesWithinWatermark(["event_id"])
    wait = F.unix_millis(F.current_timestamp()) - F.unix_millis("ingest_time")
    # Calculée dans une colonne à part : observe() refuse une expression qui dépend de l'heure courante.
    ev = ev.withColumn("_wait", F.when(wait.between(0, 300000), wait))
    ev = ev.observe("attente", F.percentile_approx("_wait", [0.5, 0.95, 0.99], 1000).alias("p"))
    return add_flow_service(ev, assets)


def write_minutes(df: DataFrame, _: int) -> None:
    save(spread_percentiles(df).withColumn("day", F.to_date("minute")), "speed_traffic_minute")


class AlertSink:
    """Écrit les alertes. La première détection est posée une seule fois, le reste est réécrit à chaque passage."""

    def __init__(self, baseline: Baseline, rules: dict):
        self.baseline, self.rules, self.session = baseline, rules, None

    def _run(self, statement, params: list[tuple]) -> None:
        for f in [self.session.execute_async(statement, p) for p in params]:
            f.result()    # une erreur fait échouer le micro-lot, qui sera rejoué à l'identique

    def __call__(self, agg: DataFrame, batch_id: int) -> None:
        rows = evaluate(agg, self.baseline.get(), self.rules).limit(2000).collect()
        if not rows:
            return
        if self.session is None:
            self.session = connect()
            self.first = self.session.prepare(
                "INSERT INTO alerts_by_day (day, window_start, alert_id, first_detected_at, trigger_ingest) "
                "VALUES (?,?,?,?,?) IF NOT EXISTS")
            self.upsert = self.session.prepare(
                f"INSERT INTO alerts_by_day (day, window_start, alert_id, updated_at, {', '.join(ALERT_COLS)}) "
                f"VALUES (?,?,?,?,{','.join('?' * len(ALERT_COLS))})")
        now = dt.datetime.utcnow()
        # Dans cet ordre, et pas ensemble : si la mise à jour arrivait la première, la ligne existerait déjà,
        # IF NOT EXISTS n'écrirait rien et l'heure de première détection serait perdue.
        self._run(self.first, [(r.window_start.date(), r.window_start, r.alert_id, now, r.last_ingest) for r in rows])
        self._run(self.upsert, [(r.window_start.date(), r.window_start, r.alert_id, now, *[r[c] for c in ALERT_COLS]) for r in rows])
        log("alertes", micro_lot=batch_id, fenetres=len(rows), regles=sorted({r.rule for r in rows}))


def main() -> None:
    spark = get_spark("stream-speed")
    assets = spark.table(table("silver", "dim_assets")).cache()
    baseline = Baseline(spark)
    baseline.get()
    ck = f"{HDFS_CHECKPOINTS}{SUFFIX}"
    minutes = (read_events(spark, assets).where("service IS NOT NULL")
               .groupBy(F.window("event_time", "1 minute"), "service").agg(*traffic_aggs())
               .withColumn("minute", F.col("window.start")).drop("window"))
    q1 = (minutes.writeStream.queryName("agregats").outputMode("update").trigger(processingTime=AGG_TRIGGER)
          .option("checkpointLocation", f"{ck}/agregats").foreachBatch(write_minutes).start())
    rules = detection_rules()
    sig = (signals(read_events(spark, assets)).groupBy(F.window("event_time", rules["fenetre"]), "rule", "key")
           .agg(*signal_aggs()).withColumn("window_start", F.col("window.start")).drop("window"))
    q2 = (sig.writeStream.queryName("detection").outputMode("update").trigger(processingTime=DETECT_TRIGGER)
          .option("checkpointLocation", f"{ck}/detection").foreachBatch(AlertSink(baseline, rules)).start())
    log("streaming_demarre", requetes=[q1.name, q2.name])
    HealthReporter([q1, q2], period=1.0).start()
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
