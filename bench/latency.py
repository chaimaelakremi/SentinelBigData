"""Délai événement -> alerte sur N attaques simulées courtes et successives, plus partition chaude. latency.py N"""
import datetime as dt
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

n = int(sys.argv[1])
SC = ["force_brute", "scan_ports", "balayage_web", "exfiltration", "credential_stuffing"]
RATE = {"force_brute": 120, "scan_ports": 240, "balayage_web": 240, "exfiltration": 60, "credential_stuffing": 300}
t0 = time.time()


def one(i):
    time.sleep(i * 1.7)
    s = SC[i % len(SC)]
    subprocess.run(["docker", "exec", "sl-producer", "python", "-m", "generator.attack", s, "--duration", "25", "--rate", str(RATE[s])], capture_output=True)


with ThreadPoolExecutor(16) as p:
    list(p.map(one, range(n)))
time.sleep(12)
r = subprocess.run(["docker", "exec", "sl-api", "python", "bench/latency_read.py", str(t0)], capture_output=True, text=True)
out = json.loads(r.stdout.splitlines()[-1])
Path("evidence/performances/latence_alerte.json").write_text(json.dumps(out, indent=2, ensure_ascii=False))
print({k: v for k, v in out.items() if k != "valeurs_s"})
