#!/bin/bash
# Rejoue toutes les mesures, l'une après l'autre : deux bancs simultanés se fausseraient.
# Arguments facultatifs : noms des bancs à lancer. Chaque banc écrit son fichier dans evidence/.
cd "$(dirname "$0")/.." || exit 1
rc=0
go() { local n=$1; shift; echo "== $n"; local t=$SECONDS; "$@" || { rc=1; echo "ECHEC $n"; }; echo "== $n : $((SECONDS-t)) s"; }
want() { [ ${#SEL[@]} -eq 0 ] && return 0; for s in "${SEL[@]}"; do [ "$s" = "$1" ] && return 0; done; return 1; }
SEL=("$@")
want determinisme && go determinisme bash bench/determinisme.sh
want blocage    && go blocage    bash bench/quality_gate.sh
want resilience && go resilience python3 bench/resilience.py stream broker cassandra worker lot
want latence    && go latence    python3 bench/latency.py 30
want partition  && go partition  python3 bench/hot_partition.py
want debit      && go debit      python3 bench/throughput.py
want hive       && go hive       bash bench/hive_vs_spark.sh
want stockage   && go stockage   bash scripts/sub.sh 6 bench/storage.py
want mapreduce  && go mapreduce  bash bench/mr_vs_spark.sh
want detection  && go detection  env SUB_MEM=2200m bash scripts/sub.sh 6 spark/ml/evaluate.py
want dispersion && go dispersion bash scripts/sub.sh 6 bench/dispersion.py
want memoire    && go memoire    python3 bench/memory.py
exit $rc
