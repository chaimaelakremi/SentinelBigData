#!/bin/bash
# Raccourci : lance un script Spark depuis l'hôte, sortie filtrée.  sub.sh <coeurs> <script.py> [args]
C=$1; shift
docker exec -e BATCH_CORES="$C" $SUB_ENV sl-gateway spark-submit --master spark://spark-master:7077 --total-executor-cores "$C" \
  --executor-memory "${SUB_MEM:-1500m}" --conf spark.driver.host=gateway "$@" 2>&1 \
  | grep --line-buffered -vE '^\s+at |SLF4J|^[0-9/ :-]+ INFO|WARN|^\s*\.\.\. [0-9]+ more|^$'
exit "${PIPESTATUS[0]}"
