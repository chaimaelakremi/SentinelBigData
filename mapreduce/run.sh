#!/bin/bash
# Lance le comptage sur YARN. run.sh [avec|sans] : avec ou sans combiner.
set -euo pipefail
export JAVA_HOME=/opt/java8
C=$([ "${1:-avec}" = avec ] && echo true || echo false)
OUT=/sentinel/mr/event-count-$C
hadoop jar /opt/jobs/event-count.jar tn.enit.sentinel.EventCount -D sentinel.combiner=$C /sentinel/raw $OUT 2>&1 \
  | grep -E 'Submitted application|Job job_|completed|Launched|Map input records|Map output records|Combine|Reduce (input|output) records|shuffle bytes|Total time|ERROR|Exception|splits' || true
hdfs dfs -test -e $OUT/_SUCCESS
hdfs dfs -cat "$OUT/part-*" 2>/dev/null > data/mr-count.tsv
echo "clés : $(wc -l < data/mr-count.tsv)   total : $(awk -F'\t' '{s+=$3} END{print s}' data/mr-count.tsv)"
