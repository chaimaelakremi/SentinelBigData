"""Bronze -> Silver : typage, normalisation, quarantaine, déduplication, enrichissement."""
from __future__ import annotations

import sys
import time
from functools import reduce

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, functions as F

from common.config import SOURCES, table
from common.lake import create_tables, current_snapshot, get_state, read_increment, record_run, set_state
from common.parsing import UNIFIED, add_flow_service, parse_file_lines, parse_json, reject_reason
from common.session import get_spark

OUT = ["event_time", "ingest_time", *UNIFIED, "criticality", "account_role", "threat_category", "threat_score",
       "origin", "bronze_id", "batch_id"]


def ip_to_long(c: str):
    p = F.split(c, r"\.")
    return sum((p[i].cast("bigint") * (256 ** (3 - i)) for i in range(4)), F.lit(0).cast("bigint"))


def normalize(df: DataFrame, source: str) -> DataFrame:
    """Parse une source, quel que soit son canal d'arrivée, et ajoute le motif de rejet éventuel."""
    files = parse_file_lines(df.where("origin = 'fichier'"), source)
    stream = parse_json(df.where("origin = 'kafka'"), source)
    return files.unionByName(stream).withColumn("reason", reject_reason())


def enrich(spark: SparkSession, df: DataFrame) -> DataFrame:
    assets = spark.table(table("silver", "dim_assets"))
    users = spark.table(table("silver", "dim_users")).select("account", F.col("role").alias("account_role"))
    threat = spark.table(table("silver", "dim_threat_intel"))
    df = add_flow_service(df, assets)
    df = df.join(F.broadcast(assets.select("asset_id", "criticality")), "asset_id", "left")
    df = df.join(F.broadcast(users), "account", "left")
    n = ip_to_long("src_ip")
    t = F.broadcast(threat.select("ip_from", "ip_to", F.col("category").alias("threat_category"),
                                  F.col("score").alias("threat_score")))
    return df.withColumn("_n", n).join(t, F.col("_n").between(F.col("ip_from"), F.col("ip_to")), "left")


def merge_events(spark: SparkSession, valid: DataFrame) -> None:
    """MERGE sur event_id : un lot rejoué, ou un doublon arrivé plus tard, n'ajoute rien."""
    lo, hi = valid.agg(F.min("event_time"), F.max("event_time")).first()
    if lo is None:
        return
    valid.dropDuplicates(["event_id"]).select(*OUT).createOrReplaceTempView("_silver_in")
    # Les bornes de temps permettent à Iceberg de ne lire que les jours concernés de la cible.
    spark.sql(f"""MERGE INTO {table('silver', 'security_events')} t USING _silver_in s
        ON t.event_id = s.event_id AND t.event_time BETWEEN TIMESTAMP '{lo}' AND TIMESTAMP '{hi}'
        WHEN NOT MATCHED THEN INSERT ({', '.join(OUT)}) VALUES ({', '.join('s.' + c for c in OUT)})""")


def merge_quarantine(spark: SparkSession, bad: DataFrame) -> None:
    bad.select("bronze_id", "source_type", "reason", "raw", "origin", "batch_id").createOrReplaceTempView("_quarantine_in")
    spark.sql(f"""MERGE INTO {table('silver', 'quarantine')} t USING _quarantine_in s
        ON t.bronze_id = s.bronze_id AND t.source_type = s.source_type
        WHEN NOT MATCHED THEN INSERT (bronze_id, source_type, reason, raw, origin, batch_id, rejected_at)
        VALUES (s.bronze_id, s.source_type, s.reason, s.raw, s.origin, s.batch_id, current_timestamp())""")


def main(batch_id: str, full: bool = False) -> None:
    spark, t0 = get_spark("batch-silver"), time.time()
    create_tables(spark)
    silver, quarantine = table("silver", "security_events"), table("silver", "quarantine")
    before = (spark.table(silver).count(), spark.table(quarantine).count())
    parts, snaps = [], {}
    for s in SOURCES:
        name = table("bronze", s)
        snap = current_snapshot(spark, name)
        inc = read_increment(spark, name, None if full else get_state(spark, f"silver_from_{s}"), snap)
        if inc is not None:
            parts.append(normalize(inc, s))
            snaps[f"silver_from_{s}"] = snap
    metrics = {"lues": 0}
    if parts:
        # Sur disque seulement : une relecture complète dépasse la mémoire des exécuteurs, et le SSD suffit pour deux lectures.
        df = reduce(DataFrame.unionByName, parts).persist(StorageLevel.DISK_ONLY)
        metrics["lues"] = df.count()
        merge_quarantine(spark, df.where("reason IS NOT NULL"))
        merge_events(spark, enrich(spark, df.where("reason IS NULL")))
        # L'état avance après les deux MERGE : en cas d'arrêt avant cette ligne, le lot est rejoué sans effet.
        set_state(spark, **snaps)
    after = (spark.table(silver).count(), spark.table(quarantine).count())
    metrics.update(ajoutees=after[0] - before[0], quarantaine=after[1] - before[1], total_silver=after[0])
    metrics["doublons_ecartes"] = metrics["lues"] - metrics["ajoutees"] - metrics["quarantaine"]
    record_run(spark, batch_id, "silver", time.time() - t0, metrics)


if __name__ == "__main__":
    main(sys.argv[1], "--full" in sys.argv)
