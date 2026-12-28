#!/bin/bash
# Régénère tout l'historique dans un dossier temporaire et le compare, octet par octet, à celui en service.
# Quatre processus au lieu de huit : le résultat ne doit pas dépendre du découpage. Sortie : evidence/donnees/determinisme.json
set -euo pipefail
cd "$(dirname "$0")/.."
M=data/ground_truth/manifest.json; T=data/verif
arg() { python3 -c "import json; print(json.load(open('$M'))['$1'])"; }
trap 'rm -rf "$T"' EXIT
docker compose run --rm --no-deps -T generator python -m generator.history --out "$T" --seed "$(arg seed)" --days "$(arg days)" \
  --scale "$(arg scale)" --end "$(arg end)" --workers 4 > /dev/null
sums() { (cd "$1" && find raw ground_truth/attacks.jsonl ground_truth/events.csv -type f -print0 | LC_ALL=C sort -z | xargs -0 md5sum); }
sums data > "$T/en_service"; sums "$T" > "$T/regenere"
python3 - "$T" <<'P' | tee evidence/donnees/determinisme.json
import hashlib, json, pathlib, sys
a, b = (pathlib.Path(sys.argv[1], n).read_bytes() for n in ("en_service", "regenere"))
ligne = lambda x: {l.split()[1].decode(): l.split()[0] for l in x.splitlines()}
x, y = ligne(a), ligne(b)
print(json.dumps({"fichiers_compares": len(x), "differents": sum(x.get(k) != y.get(k) for k in x.keys() | y.keys()),
                  "octets": sum(pathlib.Path("data", k).stat().st_size for k in x), "processus": [8, 4],
                  "empreinte_en_service": hashlib.md5(a).hexdigest(), "empreinte_regeneree": hashlib.md5(b).hexdigest(), "identique": a == b}, indent=2))
sys.exit(a != b)
P
