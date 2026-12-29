"""Construit Presentation_Soutenance.pptx. Les chiffres viennent de evidence/ par chiffres.py, l'équipe de equipe.yml."""
from __future__ import annotations

import sys
from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Inches, Pt

sys.path.insert(0, str(Path(__file__).parent))
import chiffres  # noqa: E402
import equipe  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
GEN, CAP = ROOT / "livrables/rapport/gen", ROOT / "evidence/captures"
C = {k: RGBColor.from_string(v) for k, v in dict(ink="191919", muted="5F6368", line="C9CDD3", batch="257DE0", speed="D9581A", bg="FFFFFF",
                                               pale="F4F6F9", pbatch="E6F0FC", pspeed="FCEBE3", white="FFFFFF", dark="12161D").items()}
V = {k: v[0].replace(" ", "\u202f") for k, v in chiffres.main().items()}
T = equipe.team()
FONT = "Arial"
prs = Presentation()
prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)


def text(s, x, y, w, h, content, size=20, color="ink", bold=False, align="l", anchor="t", spacing=1.08):
    """content : chaîne, ou liste de paragraphes ; un paragraphe est une chaîne ou une liste de (texte, options)."""
    tb = s.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    f = tb.text_frame
    f.word_wrap = True
    f.margin_left = f.margin_right = f.margin_top = f.margin_bottom = 0
    f.vertical_anchor = {"t": MSO_ANCHOR.TOP, "m": MSO_ANCHOR.MIDDLE, "b": MSO_ANCHOR.BOTTOM}[anchor]
    for i, par in enumerate(content if isinstance(content, list) else [content]):
        p = f.paragraphs[0] if i == 0 else f.add_paragraph()
        p.alignment = {"l": PP_ALIGN.LEFT, "c": PP_ALIGN.CENTER, "r": PP_ALIGN.RIGHT}[align]
        p.line_spacing = spacing
        if i:
            p.space_before = Pt(size * .45)
        for t, o in (par if isinstance(par, list) else [(par, {})]):
            r = p.add_run()
            r.text, r.font.name = t, FONT
            r.font.size, r.font.bold = Pt(o.get("size", size)), o.get("bold", bold)
            r.font.color.rgb = C[o.get("color", color)]
    return tb


def box(s, x, y, w, h, label, kind="", size=14, bold=False):
    fill, edge = {"": ("white", "line"), "b": ("pbatch", "batch"), "s": ("pspeed", "speed"), "g": ("pale", "pale")}[kind]
    b = s.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(x), Inches(y), Inches(w), Inches(h))
    b.adjustments[0] = .08
    b.fill.solid()
    b.fill.fore_color.rgb, b.line.color.rgb, b.line.width = C[fill], C[edge], Pt(1.25)
    for e in b._element.findall('.//' + qn('a:effectRef')):      # pas d'ombre héritée du thème
        e.set('idx', '0')
    f = b.text_frame
    f.word_wrap, f.vertical_anchor = True, MSO_ANCHOR.MIDDLE
    f.margin_left = f.margin_right = Inches(.08)
    f.margin_top = f.margin_bottom = Inches(.04)
    for i, l in enumerate(label.split("\n")):
        p = f.paragraphs[0] if i == 0 else f.add_paragraph()
        p.alignment = PP_ALIGN.CENTER
        r = p.add_run()
        r.text, r.font.name, r.font.size, r.font.color.rgb = l, FONT, Pt(size if i == 0 else size - 2), C["ink" if i == 0 else "muted"]
        r.font.bold = bold or i == 0
    return b


def arrow(s, a, b, color="muted", sa=3, sb=1, dash=False, elbow=False):
    """Relie deux formes. Points d'attache : 0 haut, 1 gauche, 2 bas, 3 droite."""
    c = s.shapes.add_connector(MSO_CONNECTOR.ELBOW if elbow else MSO_CONNECTOR.STRAIGHT, 0, 0, 0, 0)
    c.begin_connect(a, sa)
    c.end_connect(b, sb)
    c.line.color.rgb, c.line.width = C[color], Pt(2)
    ln = c.line._get_or_add_ln()
    if dash:
        ln.append(ln.makeelement(qn("a:prstDash"), {"val": "dash"}))
    ln.append(ln.makeelement(qn("a:tailEnd"), {"type": "triangle"}))


def picture(s, path, x, y, w, h):
    """Image ajustée dans le cadre, centrée, sans déformation."""
    if not Path(path).exists():
        return text(s, x, y, w, h, f"[figure à produire : {Path(path).name}]", 14, "speed")
    iw, ih = Image.open(path).size
    k = min(w / iw, h / ih)
    pw, ph = iw * k, ih * k
    return s.shapes.add_picture(str(path), Inches(x + (w - pw) / 2), Inches(y + (h - ph) / 2), Inches(pw), Inches(ph))


def slide(title: str, notes: str):
    s = prs.slides.add_slide(prs.slide_layouts[5])
    t = s.shapes.title
    t.left, t.top, t.width, t.height = Inches(.7), Inches(.45), Inches(11.9), Inches(1.0)
    f = t.text_frame
    f.word_wrap, f.vertical_anchor = True, MSO_ANCHOR.TOP
    f.margin_left = f.margin_top = 0
    f.text = title
    p = f.paragraphs[0]
    p.alignment, p.line_spacing = PP_ALIGN.LEFT, 1.0
    p.runs[0].font.name, p.runs[0].font.size, p.runs[0].font.bold, p.runs[0].font.color.rgb = FONT, Pt(30), True, C["ink"]
    text(s, 12.0, 7.0, .65, .3, str(len(prs.slides)), 11, "muted", align="r")
    s.notes_slide.notes_text_frame.text = notes.strip()
    return s


def stat(s, x, y, w, value, label, color="ink", size=44):
    text(s, x, y, w, .85, value, size, color, True)
    text(s, x, y + .82, w, .9, label, 15, "muted")


# 1. Titre
s = prs.slides.add_slide(prs.slide_layouts[5])
s.background.fill.solid()
s.background.fill.fore_color.rgb = C["dark"]
t = s.shapes.title
t.left, t.top, t.width, t.height = Inches(.9), Inches(2.1), Inches(11), Inches(1.1)
t.text_frame.text = "Sentinel Lake"
p = t.text_frame.paragraphs[0]
p.alignment = PP_ALIGN.LEFT
p.runs[0].font.name, p.runs[0].font.size, p.runs[0].font.bold, p.runs[0].font.color.rgb = FONT, Pt(60), True, C["white"]
text(s, .98, 3.35, 11.5, 1.0, "Détecter une attaque contre ChimouPay en quelques secondes, avec 60 jours de mémoire", 24, "line")
text(s, .98, 5.7, 7, 1.1, [", ".join(T["membres"]), f"{T['cours']}, {T['enseignante']}"], 16, "line")
text(s, 8.4, 5.7, 4.1, 1.1, [T["ecole"], str(T["annee"])], 16, "line", align="r")
s.notes_slide.notes_text_frame.text = """Durée : 30 secondes.
Bonjour. Je présente Sentinel Lake, une plateforme qui surveille ChimouPay, un service de paiement tunisien que j'ai inventé. Toutes les données sont simulées : aucune attaque réelle n'a eu lieu, ce sont des lignes de journal.
Mon fil conducteur est une seule question, et chaque choix technique y répond."""

# 2. Problème
s = slide("Un pic de trafic : attaque ou promotion réussie ?", f"""Durée : 1 minute.
Voici le problème. Le trafic triple en quelques minutes. Est-ce une attaque, ou une campagne commerciale qui marche ?
Pour répondre il faut deux choses contradictoires. Savoir ce qui est normal pour ce service, ce jour et cette heure : cela demande des semaines d'historique. Et décider tout de suite : prévenir le lendemain qu'une base a été copiée ne sert à rien.
Dans les données, il y a {V['PicsNb']} campagnes commerciales légitimes, placées exprès pour piéger la détection. Retenez-les, j'y reviens dans les résultats.""")
for x, k, h, d in ((.7, "b", "Se souvenir", "Des semaines de données pour connaître la normale de chaque service, chaque jour, chaque heure"),
                   (6.85, "s", "Décider", "Quelques secondes entre l'événement suspect et l'alerte, sinon l'alerte arrive trop tard")):
    b = box(s, x, 2.0, 5.75, 3.0, "", k)
    text(s, x + .4, 2.35, 5, .7, h, 32, "batch" if k == "b" else "speed", True)
    text(s, x + .4, 3.2, 4.95, 1.6, d, 20)
text(s, .7, 5.55, 11.9, 1.0, "Un seuil fixe, rapide mais sans mémoire, prend une promotion pour une attaque. Un batch seul prévient le lendemain.", 20, "muted")

# 3. Architecture
s = slide("Deux chemins, reliés à deux endroits", """Durée : 1 minute 15.
En bleu, le batch. Les fichiers et les référentiels importés par Sqoop vont dans HDFS, puis dans les trois couches Iceberg : Bronze garde tout, Silver nettoie, Gold calcule.
En orange, le temps réel. Le producteur envoie dans Kafka, Spark Structured Streaming lit, écrit dans Bronze et, pour les agrégats et les alertes, dans Cassandra.
Les deux chemins se rejoignent à deux endroits. D'abord la flèche en pointillés : Gold donne au streaming la référence du normal. Sans batch, le streaming n'aurait que des seuils fixes. Ensuite l'API, qui choisit pour chaque minute quelle vue croire.""")
pg, fi, pr = box(s, .6, 1.75, 1.75, .8, "PostgreSQL\nréférentiels"), box(s, .6, 2.85, 1.75, .8, "Fichiers bruts\n60 jours"), box(s, .6, 5.3, 1.75, .8, "Producteur\nPython")
hd, br, si, go = (box(s, x, 2.3, 1.45, .8, n, "b", 16) for x, n in ((3.0, "HDFS"), (4.95, "Bronze"), (6.8, "Silver"), (8.65, "Gold")))
ka, sb, sd = box(s, 3.0, 5.3, 1.45, .8, "Kafka\n3 courtiers", "s"), box(s, 4.6, 3.85, 2.15, .8, "Streaming\nvers Bronze", "s"), box(s, 8.0, 5.3, 2.75, .8, "Streaming\nagrégats et détection", "s")
ca, api, db = box(s, 11.2, 2.15, 1.55, 1.1, "Cassandra\nvues batch\nvues speed"), box(s, 11.2, 3.95, 1.55, .75, "API\nfusion"), box(s, 11.2, 5.35, 1.55, .75, "Tableau\nde bord")
for a, b in ((pg, hd), (fi, hd), (hd, br), (br, si), (si, go), (go, ca)):
    arrow(s, a, b, "batch")
arrow(s, pr, ka, "speed")
arrow(s, ka, sd, "speed")
arrow(s, ka, sb, "speed", 0, 1, elbow=True)
arrow(s, sb, br, "speed", 0, 2)
arrow(s, go, sd, "batch", 2, 0, dash=True)
text(s, 7.55, 3.95, 1.7, .6, ["Référence", "du normal"], 13, "batch", True, "r", spacing=.9)
arrow(s, sd, ca, "speed", 3, 1, elbow=True)
arrow(s, ca, api, "muted", 2, 0)
arrow(s, api, db, "muted", 2, 0)
text(s, .7, 6.55, 11, .4, [[("Bleu : par lots", dict(color="batch", bold=True)), ("     Orange : temps réel", dict(color="speed", bold=True))]], 15)

# 4. Lambda
s = slide("Lambda plutôt que Kappa, pour trois raisons", """Durée : 1 minute.
Kappa propose un seul chemin : tout est un flux. C'est plus simple, et son argument est sérieux : dans Lambda, on risque d'écrire deux fois la même chose.
J'ai choisi Lambda pour trois raisons. La référence du normal est une médiane sur soixante jours, un calcul d'ensemble qui n'a pas sa place dans l'état d'un flux. L'attaque lente ne se voit qu'en regardant six heures à la fois. Et les événements en retard sont corrigés par le batch suivant sans rien rejouer.
Quant au reproche de la double implémentation : l'analyse des messages, les agrégats et les règles sont écrits une seule fois, dans spark/common, et importés par les deux chemins.""")
for i, (h, d) in enumerate((("La normale est un calcul d'ensemble", "Une médiane sur 60 jours, par service, jour et heure"),
                            ("L'attaque lente ne se voit que de loin", "Une tentative toutes les deux ou trois minutes, pendant des heures"),
                            ("Les retards sont corrigés tout seuls", "Le batch suivant remplace la valeur approchée"))):
    y = 1.75 + i * 1.25
    text(s, .7, y, .8, .8, str(i + 1), 40, "batch", True)
    text(s, 1.6, y + .02, 10.8, .5, h, 24, bold=True)
    text(s, 1.6, y + .52, 10.8, .5, d, 18, "muted")
box(s, .7, 5.75, 11.9, .95, "Le défaut connu de Lambda, deux codes à maintenir, est évité : les règles sont écrites une fois", "g", 17)

# 5. Données
s = slide("Des données faites pour piéger la plateforme", f"""Durée : 1 minute.
Un peu plus d'un gigaoctet brut, {V['LignesBrutes']} lignes, dans trois formats différents : texte, JSON et CSV.
Le trafic normal a un rythme de jour et de nuit, et contient des pièges légitimes : campagnes, centre d'appels derrière une seule adresse, robot d'indexation, sauvegarde nocturne, inventaire réseau.
{V['NbAttaques']} attaques sont cachées dedans, soit environ un pour cent des événements. La liste des attaques est dans un fichier à part que la détection ne lit jamais.
J'ai aussi abîmé les données volontairement, en comptant chaque défaut, pour vérifier ensuite que la chaîne les retrouve tous.""")
for i, (v, l) in enumerate(((V["GoBruts"] + "\u202fGo", "de journaux bruts, en trois formats"), (V["MillionsLignes"] + "\u202fM", "de lignes sur soixante jours"),
                            (V["NbAttaques"], f"attaques de six types, {V['PartAttaques']} % des événements"))):
    stat(s, .7 + i * 4.1, 1.8, 3.7, v, l, size=48)
for x, h, d in ((.7, "Pièges légitimes", "Campagnes commerciales, centre d'appels derrière une seule adresse, robot d'indexation, sauvegarde de nuit, inventaire réseau"),
                (6.85, "Défauts comptés", f"{V['DefDoublons']} doublons, {V['DefRetards']} retards, {V['QuarLignes']} lignes illisibles ou incomplètes")):
    box(s, x, 4.2, 5.75, 2.1, "", "g")
    text(s, x + .35, 4.45, 5.1, .5, h, 20, bold=True)
    text(s, x + .35, 5.0, 5.1, 1.2, d, 17, "muted")

# 6. Batch
s = slide("Aucune ligne ne disparaît sans être comptée", f"""Durée : 1 minute.
Bronze garde la ligne telle quelle. Silver la type, la nettoie, et supprime les doublons par un MERGE sur l'identifiant : relancer le même lot ne change rien, un test le prouve. Ce qui est illisible va en quarantaine avec un motif.
Les nombres tombent juste : {V['SilverLignes']} acceptées, plus {V['QuarLignes']} en quarantaine, plus {V['DoublonsEcartes']} doublons, redonnent exactement le total. Et ce sont exactement les défauts injectés.
Vous n'avez pas à me croire sur parole : un job MapReduce en Java, qui ne partage aucun code avec Spark, recompte les fichiers bruts. Sur {V['RapCles']} couples source et jour : {V['RapEcarts']} écart.
Si un contrôle critique échoue, la chaîne s'arrête et l'ancienne vue reste servie.""")
b1, b2, b3, b4 = (box(s, x, 1.9, 2.55, 1.35, l, k, 19) for x, l, k in ((.7, f"Brut\n{V['LignesBrutes']}", ""), (3.8, f"Bronze\n{V['LignesBrutes']}", "b"), (6.9, f"Silver\n{V['SilverLignes']}", "b"), (10.0, "Gold\nnormale, agrégats, attaques", "b")))
q, d = box(s, 3.8, 4.1, 2.55, 1.1, f"Quarantaine\n{V['QuarLignes']}", "", 17), box(s, 6.9, 4.1, 2.55, 1.1, f"Doublons écartés\n{V['DoublonsEcartes']}", "", 17)
for a, b in ((b1, b2), (b2, b3), (b3, b4)):
    arrow(s, a, b, "batch")
arrow(s, b2, q, "muted", 2, 0)
arrow(s, b3, d, "muted", 2, 0)
text(s, .7, 5.85, 11.9, .9, [[(f"{V['RapEcarts']} écart ", dict(bold=True, color="batch", size=24)), (f"sur {V['RapCles']} comptages refaits par un job MapReduce indépendant", {})]], 20)

# 7. Normale
s = slide("Une médiane, car le passé contient des attaques", f"""Durée : 1 minute.
Comment définir la normale ? Une moyenne serait faussée par les attaques passées : quelques minutes à mille échecs la tirent vers le haut, et la prochaine attaque paraît ordinaire. Je prends la médiane, et l'écart absolu médian pour la dispersion.
J'ai appris quelque chose en route. La sauvegarde quotidienne dure vingt-cinq minutes sur soixante. Sa médiane est donc zéro, et ma première version prenait cette sauvegarde pour une exfiltration. Sur l'historique complet, elle annonce {V['ExfSansQuartile']} exfiltrations ; la version retenue, qui tient compte du troisième quartile, en annonce {V['ExfRetenue']}.
Je le dis parce que c'est une correction faite après avoir regardé les alertes, sans ouvrir la vérité terrain, mais après observation.""")
text(s, .7, 1.95, 6.6, 1.6, "Par service, jour de semaine et heure : médiane et dispersion robuste", 24)
text(s, .7, 3.35, 6.6, 1.2, "Une attaque passée ne déplace pas la médiane. Elle déplacerait la moyenne.", 20, "muted")
text(s, .7, 4.7, 6.6, 1.4, "Alerte relative à partir de 6 σ", 24, "batch", True)
box(s, 7.9, 1.9, 4.7, 4.2, "", "g")
text(s, 8.25, 2.2, 4.05, .5, "Ce que la sauvegarde a révélé", 19, bold=True)
text(s, 8.25, 3.0, 4.05, 3.0, ["25 minutes d'activité dans l'heure, donc une médiane nulle", f"{V['ExfSansQuartile']} exfiltrations annoncées, contre {V['ExfRetenue']} après correction", "Correction : tenir compte du troisième quartile"], 18, "muted")

# 8. Speed
s = slide("Le streaming : une seule agrégation pour six règles", f"""Durée : 1 minute.
Six requêtes pour six règles liraient Kafka six fois. Je transforme chaque événement en signaux : une règle, une clé, une valeur. Une agrégation unique par minute suffit pour toutes les règles. La septième, l'attaque lente, est réservée au batch.
Sur les garanties, soyons précis. De Kafka vers Iceberg, la garantie est exactly-once : le checkpoint fixe les messages lus, et Iceberg valide de façon atomique. De Kafka vers Cassandra, c'est au moins une fois, rendu sans effet parce que j'écris des valeurs absolues, jamais des additions.
Je l'ai vérifié en effaçant les vues et en rejouant tout le flux : {V['RejeuEvt']} événements avant, {V['RejeuEvt']} après.""")
e, g, a, al = box(s, .7, 2.3, 1.9, 1.0, "Événement", "", 17), box(s, 3.4, 2.3, 2.7, 1.0, "Signaux\nrègle, clé, valeur", "s", 17), box(s, 6.9, 2.3, 2.7, 1.0, "Agrégation\npar minute", "s", 17), box(s, 10.4, 2.3, 2.2, 1.0, "Alerte\nexpliquée", "", 17)
for x, y in ((e, g), (g, a), (a, al)):
    arrow(s, x, y, "speed")
for x, h, d, c in ((.7, "Vers Iceberg : exactly-once", "Checkpoint et validation atomique. Un micro-lot rejoué est reconnu et ignoré.", "batch"),
                   (6.85, "Vers Cassandra : au moins une fois", "Valeurs absolues sous clé fixe. Écrire deux fois ne change rien.", "speed")):
    box(s, x, 4.1, 5.75, 2.1, "", "g")
    text(s, x + .35, 4.35, 5.1, .5, h, 19, c, True)
    text(s, x + .35, 4.95, 5.1, 1.2, d, 18, "muted")

# 9. Fusion
s = slide("La frontière : chaque minute vient d'une seule vue", f"""Durée : 1 minute 15. C'est le cœur du projet.
Les deux vues se recouvrent : le streaming a déjà compté des minutes que le batch vient de recalculer. Les additionner compterait double.
Le batch publie covered_until, l'instant jusqu'où il est complet. Avant, l'API lit le batch. À partir de là, le speed. Et covered_until n'est publié qu'en dernier : un batch qui échoue ne casse rien.
La preuve à droite. J'ai envoyé quarante événements en retard pour une minute passée. Le speed affichait {V['RetAvant']}, il est resté à {V['RetPendant']} car il les a ignorés. Après le batch, l'API rend {V['RetApres']}. Personne n'a écrit de correction : la source a changé.""")
for x, w, lab, k, y in ((.7, 4.3, "Vue batch", "b", 2.0), (3.6, 3.9, "", "s", 2.75)):
    box(s, x, y, w, .6, lab, k, 15)
text(s, 5.15, 2.75, 2.3, .6, "Vue speed", 15, bold=True, align="c", anchor="m")
box(s, .7, 4.25, 4.3, .75, "batch", "b", 18)
box(s, 5.0, 4.25, 2.5, .75, "speed", "s", 18)
l = s.shapes.add_connector(MSO_CONNECTOR.STRAIGHT, Inches(5.0), Inches(1.75), Inches(5.0), Inches(5.3))
l.line.color.rgb, l.line.width = C["ink"], Pt(2)
text(s, .7, 3.85, 4, .35, "Réponse de l'API", 14, "muted")
text(s, 3.6, 5.4, 2.8, .4, "covered_until", 16, bold=True, align="c")
text(s, 8.3, 1.8, 4.3, .8, "La même minute, lue trois fois", 18, bold=True)
for i, (v, l_, c) in enumerate(((V["RetAvant"], "avant les retards", "speed"), (V["RetPendant"], "40 retards reçus, ignorés", "speed"), (V["RetApres"], "après le batch", "batch"))):
    text(s, 8.3, 2.55 + i * 1.05, 1.2, .8, v, 38, c, True)
    text(s, 9.6, 2.77 + i * 1.05, 3.1, .5, l_, 17, "muted")
text(s, .7, 6.2, 11.9, .5, "Testé en déplaçant la frontière à chaque minute : le total ne change jamais.", 18, "muted")

# 10. Démo
s = slide("Démonstration", """Durée : bascule vers la démonstration, 8 à 10 minutes si elle est comptée à part. Sinon rester 1 minute sur cette capture.
Suivre livrables/Guide_Demo.md. L'ordre : la situation normale, l'attaque, l'alerte en direct, son explication, l'historique, puis le voyage dans le temps d'Iceberg.
Sur la capture : la bande beige est la normale apprise par le batch, la courbe est le présent, la ligne verticale est la frontière. La courbe dépasse déjà la bande avant l'attaque, car le générateur augmente les paiements en fin de mois.
Si la démonstration ne démarre pas, lancer livrables/Demo.mp4.""")
picture(s, CAP / "direct.png", .7, 1.3, 11.9, 5.6)

# 11. Détection
s = slide(f"{V['DetTrouvees']} attaques sur {V['NbAttaques']}, aucune promotion signalée", f"""Durée : 1 minute 15.
Les règles trouvent {V['DetTrouvees']} attaques sur {V['NbAttaques']}, avec une précision de {V['DetPrecision']}. La seule manquée est un scan très lent, sous le seuil.
Le point faible se voit : la précision du scan de ports est de {V['ScanPrecision']}. C'est l'inventaire réseau du lundi, un vrai scan, mais légitime. J'aurais pu l'exclure et afficher un score presque parfait. Je l'ai laissé, car cette exception aurait été écrite en connaissant la réponse.
À droite, la réponse à la question du début. Un détecteur qui ne regarde que le volume alerte à tort pendant {V['PicsNaif']} minutes de campagne. Le mien, {V['PicsNous']}, parce qu'il regarde aussi le taux d'erreur.
Une réserve honnête : j'ai écrit les attaques et les règles. Ces chiffres prouvent que la chaîne marche, pas qu'elle arrêterait un vrai attaquant.""")
picture(s, GEN / "detection.png", .6, 1.75, 7.6, 4.3)
text(s, 8.8, 1.85, 3.9, .8, "Minutes de fausse alerte pendant les campagnes", 17, bold=True)
stat(s, 8.8, 2.85, 3.8, V["PicsNaif"], "en regardant le volume seul", "muted", 48)
stat(s, 8.8, 4.45, 3.8, V["PicsNous"], "avec volume et taux d'erreur", "batch", 48)
text(s, .7, 6.4, 11.9, .5, "Données simulées : ces scores valident la chaîne, pas une protection réelle.", 16, "muted")

# 12. Modèle
s = slide("Un modèle appris ne fait pas mieux que les règles", f"""Durée : 1 minute.
J'ai entraîné quarante arbres de décision avec Spark MLlib. Découpage chronologique : quarante-deux jours pour apprendre, le reste pour tester, sinon le modèle reverrait les mêmes attaques.
Résultat : F1 de {V['ModF']} pour le modèle, {V['RegF']} pour les règles. C'est une égalité.
Mais les profils diffèrent. Le modèle est meilleur sur l'attaque lente et nettement moins bon sur le scan, le balayage et l'exfiltration, parce que le credential stuffing représente {V['ModStuffing']} % de ses exemples.
Je garde les règles : elles s'expliquent en une phrase et n'ont pas besoin d'exemples étiquetés.""")
picture(s, GEN / "modele.png", .7, 1.6, 11.9, 4.2)
text(s, .7, 6.1, 11.9, .8, [[("F1 : ", {}), (f"règles {V['RegF']}", dict(bold=True, color="batch")), (", ", {}), (f"modèle {V['ModF']}", dict(bold=True, color="speed")),
                             (". Les règles restent en service : elles s'expliquent.", {})]], 19)

# 13. Performances
s = slide("Ce que montrent les mesures", f"""Durée : 1 minute.
En direct, la moitié des alertes arrivent en moins de {V['LatMediane']} secondes, 95 % en moins de {V['LatQuatrevingtquinze']}. C'est mesuré sur {V['LatAttaques']} attaques lancées.
Le flux tient {V['DebitMax']} événements par seconde sur ce portable. Au double, il décroche. Tenir a déjà un prix : l'attente passe de {V['DebitAttenteMin']} à {V['DebitAttenteMax']} secondes. Le trafic normal est autour d'un événement par seconde.
Iceberg occupe {V['GainTaille']} fois moins que le texte. En lecture complète il est un peu plus lent que Parquet seul, {V['ReqIcebergTout']} contre {V['ReqParquetTout']} seconde : c'est le prix de ses métadonnées. Il apporte la correction, l'historique et l'atomicité.
Spark est plus rapide que MapReduce, {V['MRSpark']} contre {V['MRAvec']} secondes, mais l'écart est modeste sur ce volume.
Tout vient d'une seule machine : cela compare des solutions, cela ne prédit pas un cluster.""")
for i, (v, l, c) in enumerate(((V["LatMediane"] + "\u202fs", "de l'événement à l'alerte, en médiane", "speed"), (V["DebitMax"], "événements par seconde soutenus", "speed"),
                               (V["GainTaille"] + "\u202f×", "moins de place que le texte brut", "batch"))):
    stat(s, .7 + i * 4.1, 1.7, 3.8, v, l, c, 46)
picture(s, GEN / "stockage.png", .7, 3.7, 11.9, 2.6)
text(s, .7, 6.55, 11, .4, "Médiane de 3 essais, trait : minimum et maximum. Un seul ordinateur portable.", 14, "muted")

# 14. Résilience
s = slide("Quatre pannes provoquées, aucune ligne perdue", """Durée : 1 minute.
J'ai cassé la plateforme volontairement. Un traceur envoie des événements numérotés pendant la panne, puis je compte ce qui est arrivé dans Bronze et dans Cassandra.
Arrêt brutal du streaming, arrêt d'un courtier Kafka, redémarrage de Cassandra : autant d'événements arrivés qu'envoyés, sans doublon.
Un worker Spark tué en plein batch : ses tâches sont reprises par l'autre. Le même lot rejoué : aucun changement.
Une mesure a trouvé un vrai défaut dans mon code. En lançant trente attaques rapprochées, toutes étaient détectées mais la plupart sans heure de détection : deux écritures se croisaient. Corrigé, avec un test. C'est l'intérêt de pousser le système.
Ce que la plateforme ne tolère pas : la perte du seul DataNode ou du seul nœud Cassandra.""")
rows = [("Panne provoquée", "Envoyés", "Bronze", "Vue speed")] + [(n, V[f"Res{k}Env"], V[f"Res{k}Bronze"], V[f"Res{k}Speed"]) for n, k in
        (("Arrêt brutal des jobs de streaming", "Stream"), ("Arrêt d'un courtier Kafka sur trois", "Broker"), ("Redémarrage de Cassandra", "Cass"))]
tb = s.shapes.add_table(len(rows), 4, Inches(.7), Inches(1.7), Inches(11.9), Inches(2.4)).table
tb._tbl.tblPr.set("bandRow", "0")
for j, w in enumerate((5.9, 2.0, 2.0, 2.0)):
    tb.columns[j].width = Inches(w)
for i, r in enumerate(rows):
    for j, v in enumerate(r):
        c = tb.cell(i, j)
        c.fill.solid()
        c.fill.fore_color.rgb = C["pale" if i == 0 else "white"]
        c.vertical_anchor = MSO_ANCHOR.MIDDLE
        p = c.text_frame.paragraphs[0]
        p.alignment = PP_ALIGN.RIGHT if j else PP_ALIGN.LEFT
        run = p.add_run()
        run.text, run.font.name, run.font.size, run.font.bold = v, FONT, Pt(17), i == 0
        run.font.color.rgb = C["muted" if i == 0 else "ink"]
text(s, .7, 4.45, 11.9, 1.0, [f"Worker Spark tué pendant un batch : {V['ResWorkerDoublons']} doublon, comptages identiques", f"Même lot rejoué : {V['ResRejeuDoublons']} doublon, comptages identiques"], 19)
box(s, .7, 5.75, 11.9, .95, "Non toléré ici : la perte du seul DataNode ou du seul nœud Cassandra", "g", 17)

# 15. Limites
s = slide("Ce qui manque pour la production", """Durée : 45 secondes, puis questions.
Trois chantiers. La sécurité : rien n'est authentifié ni chiffré, c'était hors du périmètre. La redondance : trois répliques sur des machines différentes. Le retour des analystes : c'est lui qui donnerait les exceptions légitimes et les exemples étiquetés dont un modèle a besoin.
Et une limite de fond : la détection est évaluée sur des attaques que j'ai écrites.
Pour conclure : le batch se souvient, le flux décide, et une frontière dit lequel croire. Merci, je réponds volontiers à vos questions.""")
for i, (h, d) in enumerate((("Sécurité", "Authentifier, chiffrer, masquer les données personnelles"), ("Redondance", "Trois répliques sur des machines distinctes, deux NameNodes"),
                            ("Retour des analystes", "Exceptions légitimes et exemples étiquetés"), ("Données réelles", "Mesurer la détection sur des attaques écrites par d'autres"))):
    text(s, .7, 1.75 + i * .95, 3.6, .6, h, 22, bold=True)
    text(s, 4.5, 1.79 + i * .95, 8.1, .6, d, 20, "muted")
box(s, .7, 5.75, 11.9, .95, "Le batch se souvient, le flux décide, la frontière dit lequel croire", "b", 20)

prs.save(ROOT / "livrables/Presentation_Soutenance.pptx")
print("présentation :", len(prs.slides), "diapositives")
