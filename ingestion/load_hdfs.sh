#!/bin/bash
# Dépose les fichiers bruts dans HDFS. Seuls les fichiers absents sont copiés : relancer ne change rien.
set -euo pipefail
BASE=/sentinel/raw
hdfs dfs -mkdir -p $BASE
load() {
  s=$1
  hdfs dfs -mkdir -p $BASE/$s
  hdfs dfs -ls $BASE/$s 2>/dev/null | awk -F/ '/dt=/{print $NF}' | sort > /tmp/have-$s
  ls data/raw/$s | sort > /tmp/want-$s
  mapfile -t new < <(comm -13 /tmp/have-$s /tmp/want-$s)
  [ ${#new[@]} -eq 0 ] || hdfs dfs -put "${new[@]/#/data/raw/$s/}" $BASE/$s/
  echo "$s : ${#new[@]} jours copiés"
}
pids=(); for s in web_access auth_events network_flows; do load $s & pids+=($!); done
for p in "${pids[@]}"; do wait "$p"; done
hdfs dfs -put -f data/raw/complete_until.txt $BASE/complete_until.txt
hdfs dfs -du -s -h $BASE
