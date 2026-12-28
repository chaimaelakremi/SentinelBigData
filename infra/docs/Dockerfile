# Outils documentaires : LaTeX, conversion PPTX -> PDF -> images, vidéo.
FROM debian:12.8-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    latexmk texlive-latex-recommended texlive-latex-extra texlive-fonts-recommended \
    texlive-lang-french texlive-pictures lmodern cm-super poppler-utils ffmpeg \
    libreoffice-impress fonts-dejavu fonts-liberation fonts-lato \
    && rm -rf /var/lib/apt/lists/*
# Figures, extraction des chiffres et présentation.
RUN apt-get update && apt-get install -y --no-install-recommends python3-matplotlib python3-yaml python3-pil python3-lxml python3-pip \
    && pip install --no-cache-dir --break-system-packages python-pptx==1.0.2 && rm -rf /var/lib/apt/lists/*
WORKDIR /work
