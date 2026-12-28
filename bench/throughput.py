"""Paliers de charge sur une copie isolée du job speed (topics bench-*, keyspace sentinel_bench). À lancer depuis l'hôte."""
import json
import subprocess
import time
from pathlib import Path

LEVELS, SECS = [500, 2000, 4000, 8000], 60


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
    sh("docker compose run --rm --no-deps -T producer python bench/load.py 200 15")     # échauffement
    out = []
    for lv in LEVELS:
        t0 = time.time()
        gen = json.loads(sh(f"docker compose run --rm --no-deps -T producer python bench/load.py {lv} {SECS}").splitlines()[-1])
        rows = json.loads(sh(f"docker exec -e SENTINEL_KEYSPACE=sentinel_bench sl-api python bench/health_since.py {t0}").splitlines()[-1])
        time.sleep(12)
        half = {j: [r for r in v if r["ts"] > t0 + SECS * .5] for j, v in rows.items()}
        lags = {j: [r["lag"] for r in v] for j, v in half.items()}
        lat = sorted(r["p95"] for r in half["detection"] if r["p95"])
        ok = all(v and max(v[len(v) // 2:]) <= max(max(v[:len(v) // 2] or [0]), lv * 5) for v in lags.values())
        out.append({**gen, "latence_p95_ms_mediane": lat[len(lat) // 2] if lat else None, "retard_max": {j: max(v or [0]) for j, v in lags.items()},
                    "micro_lot_ms_median": {j: sorted(r["ms"] for r in v)[len(v) // 2] for j, v in half.items() if v}, "soutenable": ok})
        print(out[-1], flush=True)
finally:
    logs = sh("docker logs sl-bench-speed 2>&1", False)
    Path("evidence/performances/debit_job.log").write_text("\n".join(l for l in logs.splitlines() if '"event"' in l or "ERROR" in l)[-20000:])
    sh("docker rm -f sl-bench-speed", False)
    for t in ("web-access", "auth-events", "network-flows"):
        sh(f"{K} --delete --topic bench-{t}", False)
    sh("docker exec sl-cassandra cqlsh -e 'DROP KEYSPACE IF EXISTS sentinel_bench'", False)
    sh("docker compose --profile speed up -d stream-speed producer")
Path("evidence/performances/debit.json").write_text(json.dumps(out, indent=2))
