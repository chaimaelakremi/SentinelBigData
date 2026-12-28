"""Équivalent Spark du job MapReduce, sur les mêmes fichiers bruts, puis rapprochement avec MapReduce et Bronze."""
import sys

from pyspark.sql import functions as F

from common.config import HDFS_RAW, SOURCES, table
from common.session import get_spark, write_evidence

RE = {"web_access": r"\[(\d{2}/[A-Z][a-z]{2}/\d{4}):\d{2}:\d{2}:\d{2}", "auth_events": r'"event_time": ?"(\d{4}-\d{2}-\d{2})T\d{2}:\d{2}:\d{2}',
      "network_flows": r"^[^,]*,(\d{4}-\d{2}-\d{2})T\d{2}:\d{2}:\d{2}"}


def day(col, s):
    d = F.regexp_extract(col, RE[s], 1)
    if s == "web_access":
        d = F.coalesce(F.to_date(F.when(d.rlike(r"/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/"), d), "dd/MMM/yyyy").cast("string"), F.lit(""))
    return F.when(d == "", "invalide").otherwise(d)


def count(frames):
    out = {}
    for s, df in frames.items():
        out.update({(s, r[0]): r[1] for r in df.groupBy(day(F.col(df.columns[0]), s)).count().collect()})
    return out


spark = get_spark("bench-count")
spark_raw = count({s: spark.read.text(f"{HDFS_RAW}/{s}/dt=*") for s in SOURCES})
print("clés", len(spark_raw), "total", sum(spark_raw.values()))
if "--rapprocher" in sys.argv:
    mr = {tuple(l.split("\t")[:2]): int(l.split("\t")[2]) for l in open("/app/data/mr-count.tsv")}
    bronze = count({s: spark.table(table("bronze", s)).where("origin='fichier'").select("raw") for s in SOURCES})
    diff = [k for k in set(mr) | set(spark_raw) | set(bronze) if not mr.get(k) == spark_raw.get(k) == bronze.get(k)]
    silver = spark.table(table("silver", "security_events")).where("origin='fichier'").groupBy("source_type").count().collect()
    quar = spark.table(table("silver", "quarantine")).where("origin='fichier'").groupBy("source_type", "reason").count().collect()
    res = {"cles_comparees": len(mr), "ecarts": len(diff), "exemples_ecarts": [str(d) for d in diff[:5]],
           "par_source": {s: {"brut_mapreduce": sum(v for k, v in mr.items() if k[0] == s), "brut_spark": sum(v for k, v in spark_raw.items() if k[0] == s),
                              "bronze": sum(v for k, v in bronze.items() if k[0] == s), "silver": next(r[1] for r in silver if r[0] == s),
                              "quarantaine": {r[1]: r[2] for r in quar if r[0] == s}} for s in SOURCES}}
    for v in res["par_source"].values():
        v["doublons_ecartes"] = v["bronze"] - v["silver"] - sum(v["quarantaine"].values())
    write_evidence("donnees/rapprochement.json", res)
    print(res)
