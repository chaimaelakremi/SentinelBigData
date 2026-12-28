#!/bin/bash
# Vérifie qu'un arrêt suivi d'une reprise laisse la plateforme intacte, comme après l'extinction de la machine.
# La vérification depuis zéro ne voit pas ces défauts : elle crée des conteneurs neufs. Sortie : evidence/arret_reprise.txt
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1; set -a; . ./.env; set +a
OUT=evidence/arret_reprise.txt; : > "$OUT"
ALL="--profile core --profile speed --profile serving --profile orchestration --profile monitoring"
run() { echo "\$ $*" | tee -a "$OUT"; local t=$SECONDS; "$@" > .verification.log 2>&1; local rc=$?
  echo "  code $rc, $((SECONDS-t)) s" | tee -a "$OUT"; [ $rc -eq 0 ] || { tail -30 .verification.log; exit $rc; }; }
# Total des sept jours qui précèdent la frontière : il ne doit pas bouger.
total() { python3 - "$PORT_API" "${1:-}" <<'P'
import datetime as dt, json, sys, urllib.parse, urllib.request
get = lambda u: json.load(urllib.request.urlopen(f"http://localhost:{sys.argv[1]}{u}"))
cu = sys.argv[2] or get("/api/platform")["state"]["covered_until"]
q = urllib.parse.urlencode({"grain": "hour", "end": cu, "start": (dt.datetime.fromisoformat(cu) - dt.timedelta(days=7)).isoformat()})
print(cu, sum(p["events"] or 0 for p in get("/api/traffic?" + q)["points"]))
P
}
read -r CU AVANT < <(total) || exit 1
echo "Avant l'arrêt : frontière $CU, $AVANT événements sur les sept jours précédents" | tee -a "$OUT"
run docker compose $ALL stop
run make demo
run make monitoring
run make airflow
sleep 60
make status 2>&1 | tee -a "$OUT"
read -r _ APRES < <(total "$CU")
echo "Après la reprise : $APRES événements sur les mêmes sept jours" | tee -a "$OUT"
[ -n "$AVANT" ] && [ "$AVANT" = "$APRES" ] && echo "Totaux identiques" | tee -a "$OUT"
