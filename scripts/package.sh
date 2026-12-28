#!/bin/bash
# Archive du code : uniquement ce que Git suit au dernier commit, donc ni données générées, ni volumes, ni .env.
set -euo pipefail
cd "$(dirname "$0")/.."
Z=livrables/Code_Source.zip; rm -f "$Z"
git archive --format=zip --prefix=sentinel-lake/ -o "$Z" HEAD -- . ':!livrables/*.pdf' ':!livrables/*.pptx' ':!livrables/*.mp4' ':!livrables/*.zip'
unzip -l "$Z" | tail -1
if unzip -l "$Z" | grep -E ' sentinel-lake/(\.env$|data/)'; then echo "ERREUR : fichier interdit dans l'archive"; exit 1; fi
