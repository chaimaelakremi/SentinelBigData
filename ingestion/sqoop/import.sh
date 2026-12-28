#!/bin/bash
# Import des référentiels PostgreSQL vers HDFS par Sqoop, exécuté sur YARN.
# Quatre imports indépendants lancés ensemble : YARN les ordonnance.
set -uo pipefail
export JAVA_HOME=/opt/java8 HADOOP_CLASSPATH="" SQOOP_HOME=/opt/sqoop
OUT=/sentinel/raw/reference
W=$(mktemp -d); cd "$W" || exit 1
declare -A SPLIT=([services]=1 [assets]=1 [users]=2 [threat_intel]=1)
import_one() {
  t=$1; m=${SPLIT[$t]}; by=(); [ "$m" -gt 1 ] && by=(--split-by account)
  # Le découpage sur une clé texte doit être autorisé explicitement par Sqoop.
  sqoop import -Dorg.apache.sqoop.splitter.allow_text_splitter=true -Dmapreduce.job.name="sqoop-$t" \
    --connect "jdbc:postgresql://postgres:5432/medinapay" --username "$POSTGRES_USER" --password-file "file://$W/pw" \
    --table "$t" --target-dir "$OUT/$t" --delete-target-dir -m "$m" "${by[@]}" \
    --fields-terminated-by '\001' --null-string '\\N' --null-non-string '\\N' \
    --outdir "$W/src-$t" --bindir "$W/bin-$t" > "$W/$t.log" 2>&1
  rc=$?
  grep -E 'Retrieved|Submitted application|Launched map tasks|ERROR' "$W/$t.log" | sed "s/^/[$t] /"
  [ $rc -eq 0 ] || tail -40 "$W/$t.log"
  return $rc
}
printf '%s' "$POSTGRES_PASSWORD" > "$W/pw"; chmod 600 "$W/pw"
pids=(); for t in services assets users threat_intel; do import_one $t & pids+=($!); done
rc=0; for p in "${pids[@]}"; do wait "$p" || rc=1; done
rm -rf "$W"; exit $rc
