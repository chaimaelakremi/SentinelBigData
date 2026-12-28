"""Mémoire réellement occupée par chaque conteneur du projet. Écrit evidence/performances/memoire_conteneurs.json."""
import datetime as dt
import json
import subprocess
from pathlib import Path

U = {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024}
out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}"], capture_output=True, text=True, check=True).stdout
mio = {}
for line in out.splitlines():
    name, used = line.split()[:2]
    if name.startswith("sl-"):
        mio[name] = round(float(used[:-3]) * U[used[-3:]], 1)
p = Path(__file__).resolve().parents[1] / "evidence/performances/memoire_conteneurs.json"
p.write_text(json.dumps({"releve": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "mio": dict(sorted(mio.items())), "total_mio": round(sum(mio.values()), 1)}, indent=2))
print(p.name, len(mio), "conteneurs,", round(sum(mio.values())), "Mio")
