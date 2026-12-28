#!/bin/bash
# Régénère les documents à partir de livrables/equipe.yml et de evidence/. Tout tourne dans l'image sentinel-lake/docs.
#   docs.sh [strict]   strict : échoue si un chiffre du rapport n'a pas de preuve
set -euo pipefail
cd "$(dirname "$0")/.."
IMG=sentinel-lake/docs:1.0
docker image inspect $IMG >/dev/null 2>&1 || docker build -q -t $IMG -f infra/docs/Dockerfile infra/docs
docker run --rm --memory 2g -u "$(id -u):$(id -g)" -e HOME=/tmp -e MPLCONFIGDIR=/tmp -e STRICT="${1:+--strict}" -v "$PWD":/work $IMG bash -c '
set -e
python3 livrables/outils/equipe.py
python3 livrables/outils/chiffres.py $STRICT
python3 livrables/outils/figures.py 2>/dev/null | grep -v absente || true
( cd livrables/rapport && latexmk -pdf -interaction=nonstopmode -halt-on-error -outdir=/tmp/tex rapport.tex > /tmp/tex.log 2>&1 || { grep -A6 "^!" /tmp/tex.log | head -40; exit 1; }
  cp /tmp/tex/rapport.pdf ../Rapport_Big_Data_Sentinel_Lake.pdf
  echo "rapport : $(pdfinfo ../Rapport_Big_Data_Sentinel_Lake.pdf | grep Pages | tr -s " ")"
  grep -E "undefined|Overfull .hbox \(([5-9]|[0-9]{2,})" /tmp/tex/rapport.log | sort | uniq -c || true )
if [ -f livrables/outils/presentation.py ]; then python3 livrables/outils/presentation.py; fi
'
