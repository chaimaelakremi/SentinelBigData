#!/bin/bash
# Preuve du blocage : une règle critique impossible à satisfaire doit arrêter la chaîne avant Silver.
mkdir -p evidence/qualite
cat > data/rules_block.yml <<'Y'
bronze:
  - {nom: volume_minimal_irréaliste, dimension: complétude, table: web_access, critique: true, seuil: ">= 999999999", sql: "SELECT count(*) FROM {bronze}.web_access"}
Y
{
  echo '$ QUALITY_RULES=data/rules_block.yml : quality-bronze puis silver'
  docker exec -e QUALITY_RULES=data/rules_block.yml -e BATCH_ID=test-blocage sl-gateway bash -c \
    'set -e; bash scripts/batch.sh quality-bronze; echo "SILVER LANCÉ (ne doit pas apparaître)"' 2>&1 | grep -E '"event"|SILVER'
  echo "code de sortie : ${PIPESTATUS[0]}"
} | tee evidence/qualite/blocage.txt
# Remet les résultats réels en tête du tableau de bord.
docker exec -e BATCH_ID=apres-blocage sl-gateway bash scripts/batch.sh quality-bronze >/dev/null 2>&1
