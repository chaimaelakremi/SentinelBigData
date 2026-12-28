#!/bin/bash
# Chaîne batch complète, ou une seule étape. Même script pour `make batch` et pour Airflow.
#   batch.sh all | sqoop | load | reference | bronze | quality-<couche> | silver | gold | publish | maintenance
set -euo pipefail
cd /app
BATCH_ID=${BATCH_ID:-b$(date -u +%Y%m%dT%H%M%S)}
export BATCH_ID
submit() {
  spark-submit --master "${SPARK_MASTER:-spark://spark-master:7077}" --total-executor-cores "${BATCH_CORES:-6}" \
    --executor-cores 3 --executor-memory "${BATCH_MEM:-1800m}" --driver-memory 1g \
    --conf spark.driver.host="$(hostname)" "$@"
}
step() {
  case $1 in
    load) bash ingestion/load_hdfs.sh ;;
    sqoop) bash ingestion/sqoop/import.sh ;;
    reference|bronze|silver|gold|publish|maintenance) submit spark/batch/$1.py "$BATCH_ID" ${FULL:+--full} ;;
    quality-*) submit spark/quality/run.py "$BATCH_ID" "${1#quality-}" ;;
    *) echo "étape inconnue : $1" >&2; exit 2 ;;
  esac
}
if [ "${1:-all}" = all ]; then
  T0=$SECONDS
  # Le dépôt des fichiers et l'import Sqoop sont indépendants.
  step load & a=$!; step sqoop & b=$!; wait $a; wait $b
  for s in reference bronze quality-bronze silver quality-silver gold quality-gold publish; do step $s; done
  echo "{\"event\":\"batch_termine\",\"batch_id\":\"$BATCH_ID\",\"secondes\":$((SECONDS-T0))}"
else
  step "$1"
fi
