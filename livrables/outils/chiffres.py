"""Transforme evidence/ en macros LaTeX : aucun chiffre mesuré n'est tapé à la main dans le rapport.

Écrit gen/chiffres.tex (une macro par valeur) et gen/index_chiffres.tex (annexe : valeur et fichier de preuve).
"""
from __future__ import annotations

import csv
import json
import re
import statistics as st
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
EV, GEN = ROOT / "evidence", ROOT / "livrables/rapport/gen"
VALUES: dict[str, tuple[str, str, str]] = {}      # nom -> (valeur, libellé, fichier)
MISSING: list[str] = []
# Les libellés de l'annexe sont construits avec les clés des fichiers de preuve ; ceci les rend lisibles.
CLAIR = {"mapreduce_avec_combiner": "MapReduce avec combiner", "mapreduce_sans_combiner": "MapReduce sans combiner", "spark": "Spark",
         "texte_brut": "texte brut", "parquet": "Parquet", "iceberg": "Iceberg", "une_journee": "une journée",
         "periode_complete": "toute la période", "apres": "après", "modele": "modèle", "regles": "règles", "precision": "précision",
         "regles_ou_modele": "règles ou modèle", "arret_streaming": "arrêt du streaming", "arret_broker": "arrêt d'un courtier",
         "redemarrage_cassandra": "redémarrage de Cassandra", "arret_worker": "arrêt d'un worker", "rejeu_lot": "rejeu du lot",
         "malformee": "lignes malformées", "horodatage_invalide": "horodatages invalides", "champ_manquant": "champs manquants",
         "casse": "casse incohérente", "doublon": "doublons", "retard": "retards"}


def fr(x, d: int = 0) -> str:
    s = f"{float(x):,.{d}f}".replace(",", " ").replace(".", ",")
    return s


def js(f: str):
    return json.loads((EV / f).read_text())


def put(name: str, label: str, file: str, fn, d: int = 0) -> None:
    try:
        v = fn()
        v = fr(v, d) if isinstance(v, (int, float)) and not isinstance(v, bool) else str(v)
    except (OSError, KeyError, IndexError, TypeError, ValueError) as e:
        MISSING.append(f"{name} ({file}) : {type(e).__name__} {e}")
        v = "??"
    label = re.sub(r"[a-z_]+", lambda m: CLAIR.get(m.group(), m.group()), label).replace(", f1", ", F1")
    VALUES[name] = (v, label[0].upper() + label[1:], file)


def write_techniques() -> None:
    """Tableau des résultats par technique : évaluation sur l'historique et délai mesuré en direct."""
    names = {"force_brute": "Force brute", "credential_stuffing": "Credential stuffing", "scan_ports": "Scan de ports",
             "balayage_web": "Balayage web", "exfiltration": "Exfiltration", "attaque_lente": "Attaque lente"}
    try:
        per = js("detection/evaluation.json")["regles_historique_complet"]["par_scenario"]
        delay = js("performances/latence_alerte.json")["par_scenario_median_s"]
        delay["credential_stuffing"] = js("performances/latence_stuffing.json")["median_s"]
    except (OSError, KeyError) as e:
        MISSING.append(f"tableau des techniques : {type(e).__name__} {e}")
        per, delay = {}, {}
    rows = [" & ".join([n, *(str(per[k][x]) for x in ("attaques", "detectees")), *(fr(per[k][x], 3) for x in ("rappel", "precision", "f1")),
                        "batch seul" if k == "attaque_lente" else fr(delay[k], 1)]) + r" \\" for k, n in names.items() if per]
    (GEN / "techniques.tex").write_text("\n".join(rows) + "\\bottomrule\n")     # dans le fichier : LaTeX refuse un filet juste après \\input


def main() -> dict[str, tuple[str, str, str]]:
    f = "donnees/manifest.json"
    m = js(f)
    tot = lambda k: sum(t[k] for t in m["totals"].values())  # noqa: E731
    put("OctetsBruts", "Volume brut (octets)", f, lambda: m["bytes"])
    put("GoBruts", "Volume brut (Go)", f, lambda: m["bytes"] / 1e9, 2)
    put("MoBruts", "Volume brut (Mo)", f, lambda: m["bytes"] / 1e6)
    put("LignesBrutes", "Lignes brutes", f, lambda: tot("lines"))
    put("MillionsLignes", "Lignes brutes (millions)", f, lambda: tot("lines") / 1e6, 1)
    put("FichiersBruts", "Fichiers bruts", f, lambda: m["files"])
    put("DetermFichiers", "Fichiers identiques après régénération", "donnees/determinisme.json",
        lambda: (d := js("donnees/determinisme.json"))["fichiers_compares"] - d["differents"])
    put("NbAttaques", "Attaques simulées dans l'historique", f, lambda: m["attacks"])
    put("EvtAttaques", "Événements d'attaque", f, lambda: m["attack_events"])
    put("PartAttaques", "Part des événements d'attaque (%)", f, lambda: 100 * m["attack_events"] / tot("events"), 2)
    for s, n in (("web_access", "Web"), ("auth_events", "Auth"), ("network_flows", "Net")):
        put(f"Lignes{n}", f"Lignes {s}", f, lambda s=s: m["totals"][s]["lines"])
        put(f"Mo{n}", f"Volume {s} (Mo)", f, lambda s=s: m["bytes_by_source"][s] / 1e6)
    for k, n in (("malformee", "Malformees"), ("horodatage_invalide", "Horodatages"), ("champ_manquant", "Manquants"), ("casse", "Casse"), ("doublon", "Doublons"), ("retard", "Retards")):
        put(f"Def{n}", f"Défauts injectés : {k}", f, lambda k=k: tot(k))
    f = "donnees/rapprochement.json"
    r = js(f)
    par = r["par_source"]
    put("RapCles", "Couples source et jour comparés", f, lambda: r["cles_comparees"])
    put("RapEcarts", "Écarts de comptage", f, lambda: r["ecarts"])
    put("SilverLignes", "Lignes acceptées en Silver", f, lambda: sum(p["silver"] for p in par.values()))
    put("QuarLignes", "Lignes en quarantaine", f, lambda: sum(sum(p["quarantaine"].values()) for p in par.values()))
    put("DoublonsEcartes", "Doublons écartés", f, lambda: sum(p["doublons_ecartes"] for p in par.values()))
    for s, n in (("web_access", "Web"), ("auth_events", "Auth"), ("network_flows", "Net")):
        put(f"Silver{n}", f"Silver {s}", f, lambda s=s: par[s]["silver"])
        put(f"Quar{n}", f"Quarantaine {s}", f, lambda s=s: sum(par[s]["quarantaine"].values()))
        put(f"Doub{n}", f"Doublons {s}", f, lambda s=s: par[s]["doublons_ecartes"])
    f = "donnees/couches.json"
    g = lambda k: js(f)["gold"][k]  # noqa: E731
    put("GoldMinutes", "Lignes de gold.traffic_minute", f, lambda: g("traffic_minute"))
    put("GoldReference", "Lignes de gold.activity_baseline", f, lambda: g("activity_baseline"))
    put("GoldFenetres", "Fenêtres d'alerte de gold.detections", f, lambda: g("detections"))
    put("GoldAttaques", "Attaques de gold.attack_summary", f, lambda: g("attack_summary"))
    put("NbControles", "Contrôles qualité exécutés", f, lambda: len(js(f)["qualite"]))
    put("NbControlesOK", "Contrôles qualité réussis", f, lambda: sum(q["passed"] for q in js(f)["qualite"]))
    f = "donnees/batch_complet.json"
    put("BatchTotal", "Durée du premier batch complet (s)", f, lambda: js(f)["secondes"])
    f = "performances/mr_vs_spark.csv"
    t: dict[str, list[float]] = {}
    for row in csv.DictReader((EV / f).open()):
        t.setdefault(row["moteur"], []).append(float(row["secondes"]))
    for k, n in (("mapreduce_avec_combiner", "MRAvec"), ("mapreduce_sans_combiner", "MRSans"), ("spark", "MRSpark")):
        put(n, f"{k}, médiane (s)", f, lambda k=k: st.median(t[k]), 1)
        put(n + "Min", f"{k}, minimum (s)", f, lambda k=k: min(t[k]), 1)
        put(n + "Max", f"{k}, maximum (s)", f, lambda k=k: max(t[k]), 1)

    def counter(file: str, key: str) -> int:
        for line in (EV / file).read_text().splitlines():
            if key + "=" in line:
                return int(line.split("=")[1])
        raise KeyError(key)
    put("CombinerSortie", "Enregistrements après combiner", "mapreduce/avec_combiner.txt", lambda: counter("mapreduce/avec_combiner.txt", "Combine output records"))
    put("ShuffleAvec", "Octets transférés avec combiner", "mapreduce/avec_combiner.txt", lambda: counter("mapreduce/avec_combiner.txt", "Reduce shuffle bytes"))
    put("ShuffleSans", "Octets transférés sans combiner", "mapreduce/sans_combiner.txt", lambda: counter("mapreduce/sans_combiner.txt", "Reduce shuffle bytes"))
    put("ShuffleSansMo", "Transfert sans combiner (Mo)", "mapreduce/sans_combiner.txt", lambda: counter("mapreduce/sans_combiner.txt", "Reduce shuffle bytes") / 1e6, 1)
    f = "performances/stockage.json"
    s_ = js(f)
    for k, n in (("texte_brut", "Brut"), ("parquet", "Parquet"), ("iceberg", "Iceberg")):
        put(f"Taille{n}", f"Taille {k} (Mo)", f, lambda k=k: s_["tailles_octets"][k] / 1e6, 1)
        for q, w in (("une_journee", "Jour"), ("periode_complete", "Tout")):
            put(f"Req{n}{w}", f"{k}, {q}, médiane (s)", f, lambda k=k, q=q: s_["requetes"][q][k]["mediane"], 2)
            put(f"Req{n}{w}Min", f"{k}, {q}, minimum (s)", f, lambda k=k, q=q: s_["requetes"][q][k]["min"], 2)
            put(f"Req{n}{w}Max", f"{k}, {q}, maximum (s)", f, lambda k=k, q=q: s_["requetes"][q][k]["max"], 2)
    put("GainTaille", "Rapport de taille texte sur Iceberg", f, lambda: s_["tailles_octets"]["texte_brut"] / s_["tailles_octets"]["iceberg"], 1)
    put("ElagTotal", "Fichiers de la table partitionnée", f, lambda: s_["elagage_partition"]["fichiers_table"])
    put("ElagLus", "Fichiers lus pour une journée", f, lambda: s_["elagage_partition"]["fichiers_lus_une_journee"])
    for k, n in (("avant", "Avant"), ("apres", "Apres")):
        put(f"Comp{n}Fichiers", f"Fichiers {k} compaction", f, lambda k=k: s_["compaction"][k]["fichiers"])
        put(f"Comp{n}Temps", f"Durée {k} compaction (s)", f, lambda k=k: s_["compaction"][k]["mediane"], 2)
    f = "detection/evaluation.json"
    e = js(f)
    gl, te, mo = e["regles_historique_complet"]["global"], e["regles_periode_test"]["global"], e["modele"]
    put("DetTrouvees", "Attaques détectées", f, lambda: gl["detectees"])
    put("DetRappel", "Rappel par attaque", f, lambda: gl["rappel"], 3)
    put("DetPrecision", "Précision par fenêtre", f, lambda: gl["precision_fenetres"], 3)
    put("DetFun", "F1 global", f, lambda: gl["f1"], 3)
    put("DetFausses", "Fausses fenêtres d'alerte", f, lambda: gl["fausses_fenetres"])
    put("TestAttaques", "Attaques de la période de test", f, lambda: te["attaques"])
    put("TestTrouvees", "Attaques détectées en test", f, lambda: te["detectees"])
    put("TestPrecision", "Précision en test", f, lambda: te["precision_fenetres"], 3)
    pi = e["pics_legitimes"]
    put("PicsNb", "Campagnes commerciales", f, lambda: pi["campagnes"])
    put("PicsMinutes", "Minutes de campagne", f, lambda: pi["minutes_de_campagne"])
    put("PicsNaif", "Minutes en fausse alerte, volume seul", f, lambda: pi["minutes_en_fausse_alerte_volume_seul"])
    put("PicsNous", "Minutes en fausse alerte, nos règles", f, lambda: pi["minutes_en_fausse_alerte_nos_regles"])
    put("ScanPrecision", "Précision du scan de ports", f, lambda: e["regles_historique_complet"]["par_scenario"]["scan_ports"]["precision"], 3)
    put("ScanInventaire", "Fausses fenêtres dues à l'inventaire", f, lambda: e["origine_fausses_alertes"]["scan_ports / 10.30.0.5"])
    for k, n in (("modele", "Mod"), ("regles", "Reg"), ("regles_ou_modele", "Union")):
        for a, b in (("precision", "P"), ("rappel", "R"), ("f1", "F")):
            put(f"{n}{b}", f"{k}, {a} par unité", f, lambda k=k, a=a: mo[k][a], 3)
        put(f"{n}FP", f"{k}, faux positifs", f, lambda k=k: mo[k]["fp"])
        put(f"{n}FN", f"{k}, faux négatifs", f, lambda k=k: mo[k]["fn"])
    put("ModAUC", "Aire sous la courbe précision-rappel", f, lambda: mo["aire_precision_rappel"], 3)
    put("ModSeuil", "Seuil choisi en validation", f, lambda: mo["seuil_validation"], 2)
    put("ModUnites", "Unités de test", f, lambda: mo["test"]["unites"])
    put("ModPositives", "Unités positives de test", f, lambda: mo["test"]["positives"])
    put("ModPrevalence", "Part des positives (%)", f, lambda: 100 * mo["test"]["prevalence"], 2)
    put("ModImportance", "Importance du taux d'échec (%)", f, lambda: 100 * mo["importance"]["taux_echec"])
    put("ModStuffing", "Part du stuffing dans les positives (%)", f, lambda: 100 * mo["rappel_par_scenario"]["credential_stuffing"]["unites"] / mo["test"]["positives"])
    f = "detection/dispersion.json"
    put("ExfSansQuartile", "Exfiltrations annoncées sans le troisième quartile", f, lambda: js(f)["sans_troisieme_quartile"]["attaques"]["exfiltration"])
    put("ExfRetenue", "Exfiltrations annoncées par la version retenue", f, lambda: js(f)["version_retenue"]["attaques"]["exfiltration"])
    f = "performances/latence_alerte.json"
    for q, n in (("p50", "Mediane"), ("p95", "Quatrevingtquinze"), ("p99", "Quatrevingtdixneuf"), ("max", "Max")):
        put(f"Lat{n}", f"Événement vers alerte, {q} (s)", f, lambda q=q: js(f)["evenement_vers_alerte_s"][q], 2)
    put("LatAlertes", "Alertes mesurées", f, lambda: js(f)["alertes"])
    put("LatAttaques", "Attaques lancées pour la mesure", f, lambda: js(f)["attaques"])
    put("DemoDelai", "Commande vers alerte, démonstration filmée (s)", "demo/journal.txt",
        lambda: float(re.search(r"alerte affichée ([\d.]+) s", (EV / "demo/journal.txt").read_text())[1]), 1)
    put("LatDetectees", "Attaques détectées en direct", f, lambda: js(f)["attaques_detectees"])
    put("LatDebut", "Début d'attaque vers alerte, médiane (s)", f, lambda: js(f)["debut_attaque_vers_alerte_s"]["p50"], 1)
    put("LatDebutHaut", "Début d'attaque vers alerte, p95 (s)", f, lambda: js(f)["debut_attaque_vers_alerte_s"]["p95"], 1)
    f = "performances/debit.json"
    held = lambda: [x for x in js(f) if x.get("soutenable")]  # noqa: E731
    wait = lambda x: x["attente_p95_ms"]["dernier_quart"] / 1000  # noqa: E731
    put("DebitMax", "Dernier palier soutenu (événements/s)", f, lambda: max(x["debit_vise"] for x in held()))
    lost = lambda: next(x for x in js(f) if not x.get("soutenable"))  # noqa: E731
    put("DebitRompu", "Premier palier non soutenu (événements/s)", f, lambda: lost()["debit_vise"])
    put("DebitRetard", "Messages en attente au palier non soutenu", f, lambda: lost()["retard_max"])
    put("DebitMin", "Premier palier joué (événements/s)", f, lambda: js(f)[0]["debit_vise"])
    put("DebitAttenteMin", "Attente p95 au premier palier (s)", f, lambda: wait(js(f)[0]), 1)
    put("DebitAttenteMax", "Attente p95 au dernier palier soutenu (s)", f, lambda: wait(max(held(), key=lambda x: x["debit_vise"])), 1)
    f = "performances/partition_chaude.json"
    for i, n in enumerate(("Calme", "Brute", "Stuffing")):
        put(f"Part{n}", f"Part de la partition la plus chargée, phase {i + 1} (%)", f, lambda i=i: 100 * js(f)["phases"][i]["part_de_la_plus_chargee"])
        put(f"PartRetard{n}", f"Retard maximal, phase {i + 1} (messages)", f, lambda i=i: js(f)["phases"][i]["retard_max_messages"])
    for k, n in (("arret_streaming", "Stream"), ("arret_broker", "Broker"), ("redemarrage_cassandra", "Cass")):
        f = f"resilience/{k}.json"
        put(f"Res{n}Env", f"{k} : événements envoyés", f, lambda f=f: js(f)["envoyes"])
        put(f"Res{n}Bronze", f"{k} : lignes distinctes en Bronze", f, lambda f=f: js(f)["bronze"]["distincts"])
        put(f"Res{n}Speed", f"{k} : total de la vue speed", f, lambda f=f: js(f)["vue_speed"])
    for k, n in (("arret_worker", "Worker"), ("rejeu_lot", "Rejeu")):
        f = f"resilience/{k}.json"
        put(f"Res{n}Sec", f"{k} : durée (s)", f, lambda f=f: js(f)["secondes"])
        put(f"Res{n}Doublons", f"{k} : doublons après", f, lambda f=f: js(f)["apres"]["doublons_event_id"])
    f = "resilience/retard_2_recu_par_speed.json"
    put("RetAvant", "Minute observée avant les retards", "resilience/retard_1_avant.json", lambda: js("resilience/retard_1_avant.json")["resultat_api"])
    put("RetPendant", "Même minute, retards ignorés par le speed", f, lambda: js(f)["resultat_api"])
    put("RetApres", "Même minute après le batch", "resilience/retard_3_apres_batch.json", lambda: js("resilience/retard_3_apres_batch.json")["resultat_api"])
    f = "resilience/rejeu_speed_apres.json"
    put("RejeuEvt", "Événements après rejeu complet du flux", f, lambda: js(f)["events"])
    put("HiveIdentiques", "Requêtes identiques Hive et Spark", "hive/hive_vs_spark.json", lambda: js("hive/hive_vs_spark.json")["identiques"])

    f = "performances/memoire_conteneurs.json"
    mem = lambda p: sum(v for k, v in js(f)["mio"].items() if k.startswith(p))  # noqa: E731
    put("MemKafka", "Mémoire des trois courtiers Kafka (Go)", f, lambda: mem("sl-kafka-") * 1.048576 / 1000, 1)
    put("MemAirflow", "Mémoire d'Airflow (Go)", f, lambda: mem("sl-airflow") * 1.048576 / 1000, 1)
    put("MemApi", "Mémoire de l'API (Mo)", f, lambda: mem("sl-api") * 1.048576)
    put("MemTotal", "Mémoire de tous les conteneurs (Go)", f, lambda: mem("sl-") * 1.048576 / 1000, 1)
    put("NbDecisions", "Décisions consignées", "../docs/DECISIONS.md", lambda: sum(x.startswith("**D-") for x in (ROOT / "docs/DECISIONS.md").read_text().splitlines()))

    GEN.mkdir(parents=True, exist_ok=True)
    tex = [f"\\newcommand{{\\v{n}}}{{{v.replace(' ', chr(92) + ',')}\\xspace}}" for n, (v, _, _) in VALUES.items()]
    (GEN / "chiffres.tex").write_text("\n".join(tex) + "\n")
    write_techniques()
    esc = lambda s: s.replace("_", "\\_").replace("%", "\\%")  # noqa: E731
    rows = [f"{esc(l)} & {v.replace(' ', chr(92) + ',')} & \\fic{{{esc(fi)}}} \\\\" for v, l, fi in VALUES.values()]
    (GEN / "index_chiffres.tex").write_text("\n".join(rows) + "\n")
    return VALUES


if __name__ == "__main__":
    main()
    print(len(VALUES), "valeurs,", len(MISSING), "manquantes")
    for x in MISSING:
        print("  manque", x)
    sys.exit(1 if MISSING and "--strict" in sys.argv else 0)
