#!/bin/bash
# Preuves des bonus. evidence_bonus.sh airflow|monitoring   (captures : Playwright sur l'hôte, variable PY)
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1; set -a; . ./.env; set +a
PY=${PY:-python3}; mkdir -p evidence/orchestration evidence/monitoring evidence/captures
AF() { docker exec sl-airflow airflow "$@" 2>/dev/null; }
case $1 in
airflow)
  docker compose --profile core --profile orchestration up -d --wait airflow resourcemanager nodemanager 2>&1 | tail -1
  # Réactiver le DAG lance l'exécution de la nuit passée si elle n'a pas encore eu lieu. Sinon, on en demande une.
  AF dags unpause sentinel_batch >/dev/null; sleep 10
  RUN=$(AF dags list-runs -d sentinel_batch -o plain | awk '$3 == "running" || $3 == "queued" {print $2; exit}')
  [ -n "$RUN" ] || { RUN=manuel_$(date -u +%Y%m%dT%H%M%S); AF dags trigger -r "$RUN" sentinel_batch >/dev/null; }
  for _ in $(seq 180); do
    S=$(AF dags list-runs -d sentinel_batch -o plain | grep "$RUN" | awk '{print $3}'); [[ $S == success || $S == failed ]] && break; sleep 5
  done
  { echo "Exécution $RUN : $S"; AF tasks states-for-dag-run sentinel_batch "$RUN" -o table; } | tee evidence/orchestration/dag.txt
  AF dags pause sentinel_batch >/dev/null
  $PY - "$RUN" <<'P'
import os, sys
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    b = p.chromium.launch(executable_path=os.environ.get("CHROME", "/usr/bin/chromium"))
    g = b.new_page(viewport={"width": 1600, "height": 900}, device_scale_factor=1.5)
    u = f"http://localhost:{os.environ['PORT_AIRFLOW']}"
    g.goto(u + "/login/"); g.fill("#username", "admin"); g.fill("#password", os.environ["AIRFLOW_ADMIN_PASSWORD"]); g.click("input[type=submit]")
    g.goto(f"{u}/dags/sentinel_batch/grid?dag_run_id={sys.argv[1]}&tab=graph"); g.wait_for_timeout(9000)
    g.screenshot(path="evidence/captures/airflow.png"); b.close()
P
  [ "$S" = success ] ;;
monitoring)
  docker compose --profile monitoring up -d 2>&1 | tail -1; sleep 75
  curl -s "localhost:$PORT_PROMETHEUS/api/v1/targets" | $PY -c "
import json,sys
for t in sorted(json.load(sys.stdin)['data']['activeTargets'],key=lambda t:t['labels']['job']): print(t['labels']['job'],t['labels']['instance'],t['health'],t['lastError'][:80])" | tee evidence/monitoring/cibles.txt
  curl -s "localhost:$PORT_PROMETHEUS/api/v1/rules" | $PY -c "
import json,sys
for g in json.load(sys.stdin)['data']['groups']:
    for r in g['rules']: print(r['name'],r['state'])" | tee evidence/monitoring/regles.txt
  $PY - <<'P'
import os
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    b = p.chromium.launch(executable_path=os.environ.get("CHROME", "/usr/bin/chromium"))
    g = b.new_page(viewport={"width": 1600, "height": 1190}, device_scale_factor=1.5)
    g.goto(f"http://localhost:{os.environ['PORT_GRAFANA']}/d/sentinel?from=now-15m&to=now&kiosk&theme=light"); g.wait_for_timeout(9000)
    g.screenshot(path="evidence/captures/grafana.png"); b.close()
P
  ! grep -q ' down ' evidence/monitoring/cibles.txt ;;
esac
