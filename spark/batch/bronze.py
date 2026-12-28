"""Fichiers bruts -> Bronze. Aucune correction, aucune suppression."""
from __future__ import annotations

import sys
import time

from pyspark.sql import functions as F

from common.config import HDFS_RAW, SOURCES, table
from common.lake import create_tables, current_snapshot, record_run
from common.session import get_spark


def list_files(spark, source: str) -> list[str]:
    jvm = spark._jvm
    path = jvm.org.apache.hadoop.fs.Path(f"{HDFS_RAW}/{source}/dt=*/*")
    fs = path.getFileSystem(spark._jsc.hadoopConfiguration())
    return sorted(str(s.getPath()) for s in (fs.globStatus(path) or []))


def main(batch_id: str) -> None:
    spark, t0 = get_spark("batch-bronze"), time.time()
    create_tables(spark)
    metrics = {}
    for source in SOURCES:
        target = table("bronze", source)
        done = {r[0] for r in spark.table(target).where("origin = 'fichier'").select("source_file").distinct().collect()}
        # Le registre des fichiers chargés est Bronze lui-même : données et état changent dans le même commit.
        new = [f for f in list_files(spark, source) if f not in done]
        metrics[f"{source}_fichiers"] = len(new)
        if new:
            (spark.read.text(new).select(
                F.expr("uuid()").alias("bronze_id"), F.col("value").alias("raw"), F.lit("fichier").alias("origin"),
                F.input_file_name().alias("source_file"), F.lit(None).cast("string").alias("kafka_topic"),
                F.lit(None).cast("int").alias("kafka_partition"), F.lit(None).cast("bigint").alias("kafka_offset"),
                F.lit(None).cast("timestamp").alias("kafka_timestamp"), F.current_timestamp().alias("ingested_at"),
                F.lit(batch_id).alias("batch_id")).writeTo(target).append())
        metrics[f"{source}_lignes"] = spark.table(target).count()
        metrics[f"{source}_snapshot"] = current_snapshot(spark, target)
    record_run(spark, batch_id, "bronze", time.time() - t0, metrics)


if __name__ == "__main__":
    main(sys.argv[1])
