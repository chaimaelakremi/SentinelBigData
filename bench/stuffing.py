"""Délai du credential stuffing, mesuré à part : une attaque isolée par minute, pour que chacune ait sa propre alerte.

La clé de cette règle est le service. Dans bench/latency.py, des attaques rapprochées partagent donc une même alerte.
stuffing.py [N]   écrit evidence/performances/latence_stuffing.json. À lancer au début d'une minute, depuis l'hôte.
"""
import json
import subprocess
import sys
import time
from pathlib import Path

READ = """
import datetime as dt, json, sys
sys.path.insert(0, '/app')
from serving.api.store import Store
t0, now = float(sys.argv[1]), dt.datetime.now(dt.timezone.utc)
al = {a['window_start'].timestamp(): a for a in Store().alerts(dt.datetime.fromtimestamp(t0 - 120, dt.timezone.utc), now)
      if a['rule'] == 'credential_stuffing' and a['first_detected_at']}
out = []
for t in map(json.loads, open('/app/data/ground_truth/live_attacks.jsonl')):
    s = t['start_ms'] / 1000
    if t['scenario'] == 'credential_stuffing' and s >= t0:
        a = al.get(s // 60 * 60)
        out.append({'attaque': t['attack_id'], 'delai_s': round(a['first_detected_at'].timestamp() - s, 2) if a else None})
print(json.dumps(out))
"""
n, t0 = int(sys.argv[1]) if len(sys.argv) > 1 else 3, time.time()
for i in range(n):
    time.sleep(max(0, t0 + 60 * i - time.time()))
    subprocess.run(["docker", "exec", "sl-producer", "python", "-m", "generator.attack", "credential_stuffing", "--duration", "40", "--rate", "300"],
                   check=True, capture_output=True)
time.sleep(8)
r = subprocess.run(["docker", "exec", "sl-api", "python", "-c", READ, str(t0)], capture_output=True, text=True, check=True)
rows = json.loads(r.stdout.splitlines()[-1])
v = sorted(x["delai_s"] for x in rows if x["delai_s"] is not None)
out = {"attaques": len(rows), "detectees": len(v), "median_s": v[len(v) // 2] if v else None, "details": rows}
Path("evidence/performances/latence_stuffing.json").write_text(json.dumps(out, indent=2))
print("stuffing", out)
