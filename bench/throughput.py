"""Paliers de charge sur une copie isolée du job speed (topics bench-*, keyspace sentinel_bench). À lancer depuis l'hôte.

Le retard Kafka ne suffit pas à juger : chaque micro-lot prend tout ce qui est disponible, il vaut donc zéro même quand le job
ralentit. Un job dépassé se trahit par des micro-lots et une attente qui s'allongent. Un palier est déclaré soutenu si le débit visé
est atteint et si l'attente p95 du dernier quart ne dépasse pas celle du troisième quart de plus de 25 % et 500 ms.
Le plafond de messages par micro-lot, 60 000 en service, est porté à 200 000 : on mesure la limite du job, pas celle du plafond.
"""
import json
import subprocess
import time
from pathlib import Path

LEVELS, SECS = [4000, 8000, 16000, 32000], 45     # assez long pour voir l'attente se stabiliser ou dériver
OUT = Path("evidence/performances/debit.json")


def sh(c, check=True):
    r = subprocess.run(c, shell=True, capture_output=True, text=True)
    if check and r.returncode:
        raise SystemExit(c + "\n" + r.stdout[-500:] + r.stderr[-1500:])
    return r.stdout


K = "docker exec sl-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092"
for t in ("web-access", "auth-events", "network-flows"):
    sh(f"{K} --create --if-not-exists --topic bench-{t} --partitions 6 --replication-factor 3 --config min.insync.replicas=2 --config retention.ms=1800000")
sh("sed 's/KEYSPACE IF NOT EXISTS sentinel /KEYSPACE IF NOT EXISTS sentinel_bench /; s/USE sentinel;/USE sentinel_bench;/' serving/cassandra/schema.cql | docker exec -i sl-cassandra cqlsh")
sh("docker exec sl-gateway hdfs dfs -rm -r -f -skipTrash /sentinel/bench-ck")
# Le job normal est suspendu pour que la mesure porte sur un seul job.
sh("docker compose stop stream-speed producer")
sh("docker compose run -d --no-deps --name sl-bench-speed -e SENTINEL_TOPIC_PREFIX=bench- -e SENTINEL_KEYSPACE=sentinel_bench "
   "-e SENTINEL_CHECKPOINTS=hdfs://namenode:9000/sentinel/bench-ck -e SPEED_START=latest -e SPEED_MAX_OFFSETS=200000 stream-speed bash scripts/stream_submit.sh speed")
try:
    for _ in range(60):
        time.sleep(2)
        if "streaming_demarre" in sh("docker logs sl-bench-speed 2>&1"):
            break
    time.sleep(12)
    sh("docker compose run --rm --no-deps -T generator python bench/load.py 200 15")     # échauffement
    out = []
    for lv in LEVELS:
        t0 = time.time()
        res = sh(f"docker compose run --rm --no-deps -T generator python bench/load.py {lv} {SECS}", False).splitlines()
        if not res or not res[-1].startswith("{"):      # le générateur a échoué : ce n'est pas une limite du job, on le note et on s'arrête
            out.append({"debit_vise": lv, "echec": "générateur de charge interrompu"})
            OUT.write_text(json.dumps(out, indent=2))
            print(out[-1], flush=True)
            break
        gen = json.loads(res[-1])
        rows = json.loads(sh(f"docker exec -e SENTINEL_KEYSPACE=sentinel_bench sl-api python bench/health_since.py {t0}").splitlines()[-1])
        time.sleep(12)
        med = lambda v: sorted(v)[len(v) // 2] if v else None  # noqa: E731
        part = lambda j, k, lo, hi: [r[k] for r in rows[j] if t0 + SECS * lo < r["ts"] <= t0 + SECS * hi and r[k]]  # noqa: E731
        p3, p4 = med(part("detection", "p95", .5, .75)), med(part("detection", "p95", .75, 1.05))
        ok = gen["debit_reel"] >= .95 * lv and None not in (p3, p4) and p4 <= p3 * 1.25 + 500
        out.append({**gen, "attente_p95_ms": {"troisieme_quart": p3, "dernier_quart": p4}, "retard_max": max(r["lag"] for v in rows.values() for r in v),
                    "micro_lot_ms_median": {j: med(part(j, "ms", .5, 1.05)) for j in rows}, "soutenable": ok,
                    "micro_lots": [[round(r["ts"] - t0, 1), r["ms"], r["rows"], r["p95"]] for r in rows["detection"]]})
        OUT.write_text(json.dumps(out, indent=2))
        print({k: v for k, v in out[-1].items() if k != "micro_lots"}, flush=True)
finally:
    logs = sh("docker logs sl-bench-speed 2>&1", False)
    Path("evidence/performances/debit_job.log").write_text("\n".join(l for l in logs.splitlines() if '"event"' in l or "ERROR" in l)[-20000:])
    sh("docker rm -f sl-bench-speed", False)
    for t in ("web-access", "auth-events", "network-flows"):
        sh(f"{K} --delete --topic bench-{t}", False)
    sh("docker exec sl-cassandra cqlsh -e 'DROP KEYSPACE IF EXISTS sentinel_bench'", False)
    sh("docker compose --profile speed up -d stream-speed producer")
raise SystemExit(any("echec" in x for x in out))
