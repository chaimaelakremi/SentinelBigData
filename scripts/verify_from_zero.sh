#!/bin/bash
# Vérification depuis un état vide : exécute la séquence du README et note l'état obtenu dans evidence/depuis_zero.txt.
# Efface d'abord conteneurs, volumes et données DE CE PROJET (make clean).
#   END=2026-12-28T15:00:00Z scripts/verify_from_zero.sh   fixe la fin de l'historique, pour retrouver un jeu de données connu
set -uo pipefail
cd "$(dirname "$0")/.."
OUT=evidence/depuis_zero.txt; T0=$SECONDS; : > "$OUT"
run() {
  echo "\$ $*" | tee -a "$OUT"; local t=$SECONDS
  "$@" > /tmp/sentinel_step.log 2>&1; local rc=$?
  grep -E '"event": ?"(batch_termine|promotion_bloquee|publish|silver|gold)|octets|lignes|error|Error' /tmp/sentinel_step.log | tail -4 | cut -c1-300 | tee -a "$OUT"
  echo "  code $rc, $((SECONDS-t)) s" | tee -a "$OUT"
  [ $rc -eq 0 ] || { tail -30 /tmp/sentinel_step.log; exit $rc; }
}
run make clean
{ echo "Volumes restants du projet : $(docker volume ls -q | grep -c '^sentinel-lake')"; } | tee -a "$OUT"
run make build
run make up
run make seed ${END:+END=$END}
run make batch
grep batch_termine /tmp/sentinel_step.log | tail -1 | sed 's/.*{"event"/{"event"/' > evidence/donnees/batch_complet.json
run make stream
sleep 60
make status 2>&1 | tee -a "$OUT"
echo "Durée totale : $((SECONDS-T0)) s" | tee -a "$OUT"
