"""Partition chaude : répartition des messages d'auth-events par partition, au calme puis pendant deux attaques.

La clé Kafka est l'adresse source. Une force brute (une adresse) charge une seule partition, un credential stuffing
(beaucoup d'adresses) se répartit. À lancer depuis l'hôte ; le relevé tourne dans sl-producer.
"""
import json
import subprocess
import time
from pathlib import Path

READ = """
import json, sys
sys.path.insert(0, "/app")
from confluent_kafka import Consumer, TopicPartition
from generator import live
import os
c = Consumer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"), "group.id": "releve"})
n = len(c.list_topics("auth-events", timeout=10).topics["auth-events"].partitions)
print(json.dumps([c.get_watermark_offsets(TopicPartition("auth-events", i), timeout=10)[1] for i in range(n)]))
"""
SECS, RATE = 40, 6000


def offsets() -> list[int]:
    r = subprocess.run(["docker", "exec", "-i", "sl-producer", "python", "-"], input=READ, capture_output=True, text=True)
    if r.returncode:
        raise SystemExit(r.stderr[-800:])
    return json.loads(r.stdout.splitlines()[-1])


def phase(name: str, scenario: str | None) -> dict:
    t0, a = time.time(), offsets()
    if scenario:
        subprocess.run(["docker", "exec", "sl-producer", "python", "-m", "generator.attack", scenario, "--duration", str(SECS), "--rate", str(RATE)],
                       check=True, capture_output=True)
    else:
        time.sleep(SECS)
    b = offsets()
    d = [y - x for x, y in zip(a, b)]
    r = subprocess.run(["docker", "exec", "sl-api", "python", "bench/health_since.py", str(t0)], capture_output=True, text=True)
    rows = json.loads(r.stdout.splitlines()[-1])["detection"]
    out = {"phase": name, "messages_par_partition": d, "total": sum(d), "part_de_la_plus_chargee": round(max(d) / max(1, sum(d)), 3),
           "retard_max_messages": max([x["lag"] for x in rows] or [0]), "micro_lot_ms_max": max([x["ms"] for x in rows] or [0])}
    print(out, flush=True)
    return out


res = [phase("calme", None), phase("force_brute, une seule adresse", "force_brute"), phase("credential_stuffing, adresses multiples", "credential_stuffing")]
Path("evidence/performances/partition_chaude.json").write_text(json.dumps({"debit_attaque_par_minute": RATE, "duree_s": SECS, "phases": res}, indent=2, ensure_ascii=False))
