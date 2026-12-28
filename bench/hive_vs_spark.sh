#!/bin/bash
# Les mêmes requêtes HiveQL par Beeline et par Spark SQL : les résultats doivent être identiques.
set -uo pipefail
mkdir -p evidence/hive
cat > data/hive_queries.sql <<'Q'
SELECT service, count(*) n, sum(events) e, sum(errors) r FROM gold.traffic_hourly WHERE hour < '2100-01-01' GROUP BY service ORDER BY service
SELECT rule, count(*) n, sum(windows) w, max(duration_min) d FROM gold.attack_summary GROUP BY rule ORDER BY rule
SELECT service, dow, hour, median, sigma FROM gold.activity_baseline WHERE metric = 'events' AND dow = 1 AND hour IN (2, 14) ORDER BY service, hour
SELECT asset_id, sum(hostile_events) h, max(criticality) c FROM gold.asset_exposure_daily GROUP BY asset_id ORDER BY h DESC, asset_id LIMIT 10
SELECT src_ip, max(score) s, sum(failures) f FROM gold.source_risk_daily GROUP BY src_ip ORDER BY s DESC, f DESC, src_ip LIMIT 10
Q
cat > data/spark_side.py <<'P'
import datetime
from common.session import get_spark
s = get_spark("hive-vs-spark")
fmt = lambda v: "NULL" if v is None else str(v)
print("@@" + "@@".join("\n".join("\t".join(fmt(v) for v in r) for r in s.sql(q.replace("gold.", "lake.gold.")).collect()) for q in open("/app/data/hive_queries.sql").read().splitlines()))
P
(scripts/sub.sh 4 data/spark_side.py | sed -n '/^@@/,$p' > data/spark_out.txt) &
S=$(sed 's/$/; SELECT "@@";/' data/hive_queries.sql)
FMT=tsv2 scripts/hive.sh "$S" > data/hive_out.txt; wait
python3 - <<'P'
import json
def norm(c):
    try: return round(float(c), 4)
    except ValueError: return c
qs = open("data/hive_queries.sql").read().splitlines()
sp = [b.strip().splitlines() for b in open("data/spark_out.txt").read().split("@@")[1:]]
raw, hv = [], []
for l in open("data/hive_out.txt").read().splitlines():
    if l.strip() in ("@@", "_c0", '"@@"'):
        if l.strip() == "@@": hv.append(raw[1:]); raw = []
    elif "\t" in l: raw.append(l)
res = []
for q, a, b in zip(qs, hv, sp):
    x, y = ([[norm(c) for c in l.split("\t")] for l in t] for t in (a, b))
    res.append({"requete": q, "lignes": len(x), "identique": x == y and bool(x), "hive": a[:3], "spark": b[:3]})
json.dump({"requetes": len(res), "identiques": sum(r["identique"] for r in res), "detail": res}, open("evidence/hive/hive_vs_spark.json", "w"), indent=2, ensure_ascii=False)
print(len(res), "requêtes,", sum(r["identique"] for r in res), "identiques")
P
