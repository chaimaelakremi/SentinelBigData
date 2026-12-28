"""Taille et temps de requête : texte brut, Parquet, Iceberg ; effet de la partition et de la compaction."""
import statistics
import time

from pyspark.sql import functions as F

from common.config import HDFS_RAW, table
from common.parsing import parse_file_lines
from common.session import get_spark, log, write_evidence

spark = get_spark("bench-storage")
fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())
P = lambda p: spark._jvm.org.apache.hadoop.fs.Path(p)  # noqa: E731
size = lambda p: fs.getContentSummary(P(p)).getLength()  # noqa: E731
TMP, LAB = "hdfs://namenode:9000/sentinel/bench", "lake.lab"
spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {LAB}")
COLS = ["event_id", "event_time", "service", "src_ip", "account", "action", "target", "status_code", "bytes", "latency_ms", "user_agent"]
raw = lambda: parse_file_lines(spark.read.text(f"{HDFS_RAW}/web_access/dt=*").withColumnRenamed("value", "raw"), "web_access").where("_ok AND event_time IS NOT NULL").select(*COLS)  # noqa: E731
raw().repartition(12).write.mode("overwrite").parquet(f"{TMP}/web_parquet")
spark.sql(f"DROP TABLE IF EXISTS {LAB}.web_iceberg PURGE")
raw().writeTo(f"{LAB}.web_iceberg").using("iceberg").partitionedBy(F.days("event_time")).tableProperty("write.parquet.compression-codec", "snappy").create()
spark.read.parquet(f"{TMP}/web_parquet").createOrReplaceTempView("web_parquet")
raw().createOrReplaceTempView("web_raw")
day = spark.sql(f"SELECT date_sub(to_date(max(event_time)), 10) FROM {LAB}.web_iceberg").first()[0]
Q = {"une_journee": f"SELECT status_code, count(*) n, avg(latency_ms) l FROM {{t}} WHERE event_time >= TIMESTAMP '{day}' AND event_time < TIMESTAMP '{day}' + INTERVAL 1 DAY GROUP BY 1",
     "periode_complete": "SELECT service, count(*) n, percentile_approx(latency_ms, 0.95) p FROM {t} GROUP BY 1"}


def timed(sql, n=3):
    spark.sql(sql).collect()
    out = []
    for _ in range(n):
        t = time.time()
        spark.sql(sql).collect()
        out.append(round(time.time() - t, 3))
    return {"essais": out, "mediane": statistics.median(out), "min": min(out), "max": max(out)}


rows = spark.table(f"{LAB}.web_iceberg").count()
loc = spark.sql(f"SELECT sum(file_size_in_bytes), count(*) FROM {LAB}.web_iceberg.files").first()
res = {"lignes": rows, "tailles_octets": {"texte_brut": size(f"{HDFS_RAW}/web_access"), "parquet": size(f"{TMP}/web_parquet"), "iceberg": loc[0]}, "requetes": {}}
for name, sql in Q.items():
    res["requetes"][name] = {fmt: timed(sql.format(t=t)) for fmt, t in (("texte_brut", "web_raw"), ("parquet", "web_parquet"), ("iceberg", f"{LAB}.web_iceberg"))}
    log("requete", nom=name, **{k: v["mediane"] for k, v in res["requetes"][name].items()})
span = f"event_time >= TIMESTAMP '{day}' AND event_time < TIMESTAMP '{day}' + INTERVAL 1 DAY"
read = lambda w: spark.sql(f"SELECT count(DISTINCT _file) FROM {LAB}.web_iceberg WHERE {w}").first()[0]  # noqa: E731
res["elagage_partition"] = {"fichiers_table": loc[1], "fichiers_lus_une_journee": read(span)}
# Petits fichiers : 480 fragments, comme les laisserait un flux écrivant toutes les 15 s pendant 2 h.
spark.sql(f"DROP TABLE IF EXISTS {LAB}.petits_fichiers PURGE")
spark.conf.set("spark.sql.adaptive.enabled", "false")
spark.table(f"{LAB}.web_iceberg").repartition(480).writeTo(f"{LAB}.petits_fichiers").using("iceberg").tableProperty("write.distribution-mode", "none").create()
spark.conf.set("spark.sql.adaptive.enabled", "true")
nf = lambda: spark.sql(f"SELECT count(*), round(avg(file_size_in_bytes)/1024) FROM {LAB}.petits_fichiers.files").first()  # noqa: E731
sql = Q["periode_complete"].format(t=f"{LAB}.petits_fichiers")
a, ta = nf(), timed(sql)
spark.sql("CALL lake.system.rewrite_data_files(table => 'lab.petits_fichiers')")
b, tb = nf(), timed(sql)
res["compaction"] = {"avant": {"fichiers": a[0], "ko_moyen": a[1], **ta}, "apres": {"fichiers": b[0], "ko_moyen": b[1], **tb}}
plan = lambda s: spark._jvm.PythonSQLUtils.explainString(spark.sql(s)._jdf.queryExecution(), "formatted")  # noqa: E731
write_evidence("performances/explain.txt", "\n\n".join(f"### {n} : {f}\n{plan(q.format(t=t))}" for n, q in Q.items() for f, t in (("parquet", "web_parquet"), ("iceberg", f"{LAB}.web_iceberg"))))
write_evidence("performances/stockage.json", res)
fs.delete(P(f"{TMP}/web_parquet"), True)
log("banc_stockage", elagage=res["elagage_partition"], tailles=res["tailles_octets"], compaction={k: (v["fichiers"], v["mediane"]) for k, v in res["compaction"].items()})
