# Outils documentaires : LaTeX, conversion PPTX -> PDF -> images, vidéo.
FROM debian:12.8-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    latexmk texlive-latex-recommended texlive-latex-extra texlive-fonts-recommended \
    texlive-lang-french texlive-pictures lmodern cm-super poppler-utils ffmpeg \
    libreoffice-impress fonts-dejavu fonts-liberation fonts-lato \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /work
