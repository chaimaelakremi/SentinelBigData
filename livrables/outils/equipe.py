"""Transforme equipe.yml en macros LaTeX, et repère les lignes du code citées en annexe."""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def team() -> dict:
    return yaml.safe_load((ROOT / "livrables/equipe.yml").read_text())


if __name__ == "__main__":
    t = team()
    m = {"Membres": r"\\".join(t["membres"]), "Enseignante": t["enseignante"], "Cours": t["cours"], "Ecole": t["ecole"], "Annee": t["annee"]}
    for name, file, first, after in (("Alert", "spark/streaming/speed.py", "class AlertSink", "def main"),
                                     ("Plan", "serving/api/fusion.py", "def plan", "def _in"),
                                     ("Jour", "mapreduce/src/main/java/tn/enit/sentinel/DayExtractor.java", "    public static String day", "}")):
        src = (ROOT / file).read_text().splitlines()
        a = next(i for i, l in enumerate(src) if l.startswith(first))
        b = next(i for i, l in enumerate(src) if i > a and l.startswith(after))
        while not src[b - 1].strip():
            b -= 1
        m |= {name + "Debut": a + 1, name + "Fin": b}
    out = ROOT / "livrables/rapport/gen/equipe.tex"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("".join(f"\\newcommand{{\\{k}}}{{{v}}}\n" for k, v in m.items()))
