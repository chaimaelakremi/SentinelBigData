"""Graphiques du rapport, tracés uniquement à partir de evidence/. Sortie vectorielle dans rapport/gen/."""
from __future__ import annotations

import csv
import json
import statistics as st
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
EV, OUT = ROOT / "evidence", ROOT / "livrables/rapport/gen"
INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"
plt.rcParams.update({"font.family": "Lato", "font.size": 9, "axes.edgecolor": GRID, "axes.labelcolor": MUTED, "xtick.color": MUTED,
                     "ytick.color": INK, "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False, "pdf.fonttype": 42,
                     "axes.grid": True, "grid.color": GRID, "grid.linewidth": .6, "axes.axisbelow": True, "ytick.major.size": 0, "xtick.major.size": 0})
fr = lambda x, d=1: f"{x:,.{d}f}".replace(",", "\u202f").replace(".", ",")  # noqa: E731
js = lambda f: json.loads((EV / f).read_text())  # noqa: E731
NOMS = {"force_brute": "Force brute", "credential_stuffing": "Credential stuffing", "scan_ports": "Scan de ports", "balayage_web": "Balayage web",
        "exfiltration": "Exfiltration", "attaque_lente": "Attaque lente"}


def bars(ax, labels, vals, color, d=1, unit="", err=None):
    y = range(len(vals))[::-1]
    ax.barh(y, vals, height=.55, color=color)
    if err:
        ax.hlines(y, [e[0] for e in err], [e[1] for e in err], color=INK, lw=1)
    top = max([e[1] for e in err] if err else vals)
    for i, v in zip(y, vals):
        ax.text((err[len(vals) - 1 - i][1] if err else v) + top * .015, i, fr(v, d) + unit, va="center", color=INK, fontsize=8.5)
    ax.set_yticks(list(y), labels)
    ax.set_xlim(0, top * 1.16)
    ax.xaxis.set_major_formatter(lambda x, _: f"{x:g}".replace(".", ","))
    ax.grid(axis="y", visible=False)


def save(fig, name):
    fig.savefig(OUT / f"{name}.pdf", bbox_inches="tight", pad_inches=.04)
    fig.savefig(OUT / f"{name}.png", bbox_inches="tight", pad_inches=.04, dpi=220)
    plt.close(fig)


def stockage():
    s, k = js("performances/stockage.json"), ("texte_brut", "parquet", "iceberg")
    fig, ax = plt.subplots(1, 3, figsize=(7.2, 1.5), sharey=True, gridspec_kw={"wspace": .12})
    lab = ["Texte brut", "Parquet", "Iceberg"]
    bars(ax[0], lab, [s["tailles_octets"][x] / 1e6 for x in k], BLUE, 0)
    ax[0].set_xlabel("Taille (Mo)")
    for a, q, t in ((ax[1], "une_journee", "Une journée (s)"), (ax[2], "periode_complete", "Toute la période (s)")):
        r = s["requetes"][q]
        bars(a, lab, [r[x]["mediane"] for x in k], BLUE, 2, err=[(r[x]["min"], r[x]["max"]) for x in k])
        a.set_xlabel(t)
    save(fig, "stockage")


def mapreduce():
    t = {}
    for r in csv.DictReader((EV / "performances/mr_vs_spark.csv").open()):
        t.setdefault(r["moteur"], []).append(float(r["secondes"]))
    k = ("mapreduce_sans_combiner", "mapreduce_avec_combiner", "spark")
    fig, ax = plt.subplots(figsize=(5.6, 1.4))
    bars(ax, ["MapReduce sans combiner", "MapReduce avec combiner", "Spark"], [st.median(t[x]) for x in k], BLUE, 1, err=[(min(t[x]), max(t[x])) for x in k])
    ax.set_xlabel("Durée totale, soumission comprise (s)")
    save(fig, "mapreduce")


def detection():
    p = js("detection/evaluation.json")["regles_historique_complet"]["par_scenario"]
    fig, ax = plt.subplots(figsize=(5.8, 2.3))
    for i, k in enumerate(reversed(NOMS)):
        ax.barh(i + .19, p[k]["rappel"], height=.32, color=BLUE, label="Rappel" if i == 0 else None)
        ax.barh(i - .19, p[k]["precision"], height=.32, color=ORANGE, label="Précision" if i == 0 else None)
        ax.text(p[k]["rappel"] + .01, i + .19, fr(p[k]["rappel"], 3), va="center", fontsize=8)
        ax.text(p[k]["precision"] + .01, i - .19, fr(p[k]["precision"], 3), va="center", fontsize=8)
    ax.set_yticks(range(6), [NOMS[k] for k in reversed(NOMS)])
    ax.set_xlim(0, 1.1)
    ax.xaxis.set_major_formatter(lambda x, _: fr(x, 1))
    ax.grid(axis="y", visible=False)
    ax.legend(frameon=False, ncol=2, loc="lower center", bbox_to_anchor=(.5, 1), fontsize=8.5)
    save(fig, "detection")


def modele():
    m = js("detection/evaluation.json")["modele"]
    fig, ax = plt.subplots(1, 2, figsize=(7.2, 2.5), gridspec_kw={"wspace": .55, "width_ratios": [1, 1.05]})
    c = sorted((x for x in m["courbe"] if x["vp"]), key=lambda x: x["rappel"])     # sans les seuils qui ne retiennent rien
    ax[0].plot([x["rappel"] for x in c], [x["precision"] for x in c], color=ORANGE, lw=2)
    ax[0].plot(m["modele"]["rappel"], m["modele"]["precision"], "o", ms=8, color=ORANGE, mec="white", mew=1.5)
    ax[0].plot(m["regles"]["rappel"], m["regles"]["precision"], "o", ms=8, color=BLUE, mec="white", mew=1.5)
    ax[0].annotate("Modèle, seuil retenu", (m["modele"]["rappel"], m["modele"]["precision"]), (2, 9), textcoords="offset points", fontsize=8)
    ax[0].annotate("Règles", (m["regles"]["rappel"], m["regles"]["precision"]), (0, -15), textcoords="offset points", fontsize=8, ha="center")
    ax[0].set_xlabel("Rappel")
    ax[0].set_ylabel("Précision")
    ax[0].margins(.12)
    ax[0].set_ylim(.55, 1.06)
    ax[0].spines["left"].set_visible(True)
    for a in (ax[0].xaxis, ax[0].yaxis):
        a.set_major_formatter(lambda x, _: fr(x, 2))
    r = m["rappel_par_scenario"]
    for i, k in enumerate(reversed(NOMS)):
        a, b = r[k]["regles"], r[k]["modele"]
        ax[1].plot([a, b], [i, i], color=GRID, lw=3, zorder=1)
        ax[1].plot(a, i, "o", ms=8, color=BLUE, mec="white", mew=1.2, label="Règles" if i == 0 else None)
        ax[1].plot(b, i, "o", ms=8, color=ORANGE, mec="white", mew=1.2, label="Modèle" if i == 0 else None)
    ax[1].set_yticks(range(6), [NOMS[k] for k in reversed(NOMS)])
    ax[1].set_xlim(.2, 1.05)
    ax[1].xaxis.set_major_formatter(lambda x, _: fr(x, 1))
    ax[1].set_xlabel("Rappel par unité de cinq minutes")
    ax[1].legend(frameon=False, ncol=2, loc="lower center", bbox_to_anchor=(.5, 1), fontsize=8.5)
    save(fig, "modele")


def latence():
    d = js("performances/latence_alerte.json")
    v, q = sorted(d["valeurs_s"]), d["evenement_vers_alerte_s"]
    fig, ax = plt.subplots(figsize=(5.8, 1.9))
    ax.step(v, [(i + 1) / len(v) for i in range(len(v))], where="post", color=ORANGE, lw=2)
    for p, y in (("p50", .5), ("p95", .95)):
        ax.plot(q[p], y, "o", ms=7, color=ORANGE, mec="white", mew=1.5)
        ax.annotate(f"{'médiane' if p == 'p50' else 'p95'} : {fr(q[p])} s", (q[p], y), (8, -11), textcoords="offset points", fontsize=8.5)
    ax.set_xlim(0)
    ax.set_ylim(0, 1.03)
    ax.yaxis.set_major_formatter(lambda x, _: f"{x * 100:.0f} %")
    ax.set_xlabel("Délai entre le dernier événement déclencheur et l'alerte (s)")
    ax.set_ylabel("Part des alertes")
    save(fig, "latence")


def debit():
    d = [x for x in js("performances/debit.json") if "echec" not in x]
    fig, ax = plt.subplots(1, 2, figsize=(7.2, .45 * len(d) + .25), sharey=True, gridspec_kw={"wspace": .1})
    lab = [fr(x["debit_vise"], 0) + " évt/s" + ("" if x["soutenable"] else "\nnon tenu") for x in d]
    bars(ax[0], lab, [x["micro_lot_ms_median"]["detection"] / 1000 for x in d], ORANGE, 1)
    ax[0].set_xlabel("Durée médiane d'un micro-lot (s)")
    bars(ax[1], lab, [(x["attente_p95_ms"]["dernier_quart"] or 0) / 1000 for x in d], ORANGE, 1)
    ax[1].set_xlabel("Attente p95, dernier quart du palier (s)")
    save(fig, "debit")


def partition():
    d = js("performances/partition_chaude.json")["phases"]
    fig, ax = plt.subplots(1, 3, figsize=(7.2, 1.6), sharey=True, gridspec_kw={"wspace": .1})
    for a, x, t in zip(ax, d, ("Trafic normal", "Force brute, une adresse", "Credential stuffing")):
        n = x["messages_par_partition"]
        s = [100 * v / max(1, sum(n)) for v in n]
        a.bar(range(len(s)), s, width=.6, color=ORANGE)
        for i, v in enumerate(s):
            a.text(i, v + 1.5, f"{v:.0f}", ha="center", fontsize=8)
        a.set_title(t, fontsize=9, color=INK)
        a.set_xticks(range(len(s)))
        a.set_xlabel("Partition")
        a.set_ylim(0, 112)
        a.grid(axis="x", visible=False)
    ax[0].set_ylabel("Part des messages (%)")
    save(fig, "partition")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for f in (stockage, mapreduce, detection, modele, latence, debit, partition):
        try:
            f()
        except FileNotFoundError as e:
            print("figure absente", f.__name__, e.filename)
