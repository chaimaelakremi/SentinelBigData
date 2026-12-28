#!/bin/bash
# Suites indépendantes lancées ensemble ; sorties conservées dans evidence/tests/.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence/tests; pids=(); names=()
run() { n=$1; shift; "$@" > evidence/tests/$n.txt 2>&1 & pids+=($!); names+=("$n"); }
PYT="python -m pytest -q -p no:cacheprovider"
run unitaires docker compose run --rm --no-deps -T --name sl-test-unit producer $PYT tests/unit
for f in transform detection pipeline; do
  run integration_$f docker exec -e PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/app/spark:/app sl-gateway \
    python3 -m pytest -q -p no:cacheprovider tests/integration/test_$f.py
done
run alertes_techniques docker run --rm --name sl-test-promtool -v "$PWD/monitoring":/m:ro --entrypoint promtool prom/prometheus:v3.1.0 test rules /m/rules_test.yml
[ "${1:-}" = rapide ] || run bout_en_bout docker exec sl-producer $PYT tests/e2e
rc=0
for i in "${!pids[@]}"; do
  wait "${pids[$i]}" && s=OK || { s=ECHEC; rc=1; }
  echo "$s  ${names[$i]} : $(grep -E 'passed|failed|error|SUCCESS|FAILED' evidence/tests/${names[$i]}.txt | tail -1)"
done
exit $rc
