"""Pannes provoquées sur NOS conteneurs, avec comptage avant et après. resilience.py stream|broker|worker|cassandra|lot

Principe : un traceur envoie des événements numérotés (compte = traceur) pendant la panne. On compte ensuite ce qui est arrivé
dans Bronze et dans Cassandra : ni perte, ni double compte.
"""
from __future__ import annotations

import datetime as dt
import json
import subprocess
import sys
import time
from pathlib import Path

EV = Path("evidence/resilience")
now = lambda: dt.datetime.now(dt.timezone.utc)  # noqa: E731


def sh(cmd: str, check=True) -> str:
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and r.returncode:
        raise SystemExit(f"{cmd}\n{r.stdout[-800:]}\n{r.stderr[-800:]}")
    return r.stdout.strip()


def tracer(seconds: int, rate: int, tag: str) -> subprocess.Popen:
    return subprocess.Popen(f"docker exec sl-producer python bench/tracer.py envoyer {tag} {seconds} {rate}", shell=True, stdout=subprocess.PIPE, text=True)


def check(tag: str) -> dict:
    return json.loads(sh(f"docker exec sl-producer python bench/tracer.py lire {tag}").splitlines()[-1])


def bronze(tag: str) -> dict:
    out = sh(f"scripts/sub.sh 2 bench/tracer_bronze.py {tag}")
    return json.loads(next(l for l in out.splitlines()[::-1] if l.startswith("{")))


def scenario(name: str, stop: str, start: str, down: int, settle: int, extra=None) -> None:
    tag = f"{name}{now():%H%M%S}"
    r = {"scenario": name, "traceur": tag, "debut": now().isoformat(), "avant": sh("docker compose ps --format '{{.Name}} {{.Status}}' | sort")}
    p = tracer(down + 25, 10, tag)
    time.sleep(8)
    r["panne"] = {"commande": stop, "heure": now().isoformat()}
    sh(stop)
    time.sleep(down)
    if extra:
        r["pendant"] = extra()
    r["reprise"] = {"commande": start, "heure": now().isoformat()}
    sh(start)
    r["envoyes"] = json.loads(p.communicate()[0].splitlines()[-1])["envoyes"]
    time.sleep(settle)
    for _ in range(20):
        r["vue_speed"] = check(tag)["speed"]
        if r["vue_speed"] >= r["envoyes"]:
            break
        time.sleep(4)
    r["bronze"] = bronze(tag)
    r["sans_perte_ni_double"] = r["bronze"]["lignes"] == r["bronze"]["distincts"] == r["envoyes"] == r["vue_speed"]
    r["fin"] = now().isoformat()
    (EV / f"{name}.json").write_text(json.dumps(r, indent=2, ensure_ascii=False))
    print({k: r[k] for k in ("scenario", "envoyes", "vue_speed", "bronze", "sans_perte_ni_double")}, flush=True)


def counts() -> dict:
    out = sh("scripts/sub.sh 2 bench/lake_counts.py")
    return json.loads(next(l for l in out.splitlines()[::-1] if l.startswith("{")))


def batch_scenario(name: str, kill: bool) -> None:
    """Relit tout Bronze (silver --full). Avec `kill`, un worker Spark est tué en plein calcul."""
    r = {"scenario": name, "debut": now().isoformat(), "avant": counts()}
    t0 = time.time()
    p = subprocess.Popen("docker exec -e FULL=1 -e BATCH_ID=res-%s sl-gateway bash scripts/batch.sh silver 2>&1 | grep -E '\"event\"|ExecutorLost|Lost executor|Lost task'" % name, shell=True, stdout=subprocess.PIPE, text=True)
    if kill:
        time.sleep(35)
        r["panne"] = {"commande": "docker kill sl-spark-worker-2", "heure": now().isoformat()}
        sh("docker kill sl-spark-worker-2")
        time.sleep(20)
        sh("docker start sl-spark-worker-2")
    out = p.communicate()[0].splitlines()
    r.update(secondes=round(time.time() - t0, 1), journal=[l[:300] for l in out[:12]] + out[-1:], apres=counts(), fin=now().isoformat())
    a, b = r["avant"]["fichiers"], r["apres"]["fichiers"]
    r["sans_perte_ni_double"] = a == b and r["apres"]["doublons_event_id"] == 0
    (EV / f"{name}.json").write_text(json.dumps(r, indent=2, ensure_ascii=False))
    print({k: r[k] for k in ("scenario", "secondes", "avant", "apres", "sans_perte_ni_double")}, flush=True)


if __name__ == "__main__":
    EV.mkdir(parents=True, exist_ok=True)
    for s in sys.argv[1:]:
        if s == "stream":     # arrêt brutal : aucun arrêt propre, reprise sur checkpoint
            scenario("arret_streaming", "docker kill sl-stream-bronze sl-stream-speed", "docker start sl-stream-bronze sl-stream-speed", 12, 40)
        elif s == "broker":
            desc = lambda: sh("docker exec sl-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic auth-events")  # noqa: E731
            scenario("arret_broker", "docker kill sl-kafka-2", "docker start sl-kafka-2", 15, 25, desc)
        elif s == "cassandra":
            scenario("redemarrage_cassandra", "docker restart sl-cassandra", "true", 25, 45)
        elif s == "worker":
            batch_scenario("arret_worker", True)
        elif s == "lot":
            batch_scenario("rejeu_lot", False)
