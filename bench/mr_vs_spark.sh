#!/bin/bash
# MapReduce (avec et sans combiner) contre Spark, soumission comprise. 3 répétitions.
set -uo pipefail
OUT=evidence/performances/mr_vs_spark.csv; mkdir -p evidence/performances evidence/mapreduce
echo "moteur,essai,secondes" > $OUT
t() { local s; s=$(date +%s.%N); "${@:3}" > /tmp/sl-bench.txt 2>&1 || { echo "échec $1"; tail -5 /tmp/sl-bench.txt; return 1; }; echo "$1,$2,$(awk -v a="$s" -v b="$(date +%s.%N)" 'BEGIN{printf "%.1f", b-a}')" | tee -a $OUT; }
for i in 1 2 3; do
  t mapreduce_avec_combiner $i docker exec sl-gateway bash mapreduce/run.sh avec; cp /tmp/sl-bench.txt evidence/mapreduce/avec_combiner.txt
  t mapreduce_sans_combiner $i docker exec sl-gateway bash mapreduce/run.sh sans; cp /tmp/sl-bench.txt evidence/mapreduce/sans_combiner.txt
  t spark $i scripts/sub.sh 4 bench/spark_count.py
done
