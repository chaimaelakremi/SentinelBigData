"""Référentiels importés par Sqoop (texte délimité) -> Bronze puis Silver."""
from __future__ import annotations

import sys
import time

from pyspark.sql import functions as F

from common.config import HDFS_RAW, table
from common.lake import PROPS, create_tables, record_run
from common.session import get_spark

SCHEMAS = {
    "services": "service string, criticality int, owner string, port int",
    "assets": "asset_id string, ip string, service string, criticality int, owner string",
    "users": "account string, role string, usual_country string",
    "threat_intel": "id int, network string, ip_from bigint, ip_to bigint, category string, score int",
}


def main(batch_id: str) -> None:
    spark, t0 = get_spark("batch-reference"), time.time()
    create_tables(spark)
    metrics = {}
    for name, schema in SCHEMAS.items():
        df = spark.read.csv(f"{HDFS_RAW}/reference/{name}", schema=schema, sep="\u0001", nullValue="\\N").cache()
        metrics[name] = df.count()
        if not metrics[name]:
            raise SystemExit(f"référentiel vide : {name}")
        # Bronze garde chaque import ; Silver ne garde que le dernier, remplacé atomiquement.
        b = table("bronze", f"ref_{name}")
        tagged = df.withColumn("batch_id", F.lit(batch_id)).withColumn("ingested_at", F.current_timestamp())
        if spark.catalog.tableExists(b):
            tagged.writeTo(b).append()
        else:
            tagged.writeTo(b).tableProperty("format-version", "2").create()
        df.dropDuplicates().writeTo(table("silver", f"dim_{name}")).using("iceberg") \
            .tableProperty("format-version", "2").createOrReplace()
    record_run(spark, batch_id, "reference", time.time() - t0, metrics)


if __name__ == "__main__":
    main(sys.argv[1])
