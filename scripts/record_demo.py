"""Joue Guide_Demo.md sur la plateforme en marche et l'enregistre. Rien n'est simulé : le tableau de bord est le vrai,
et le panneau du bas affiche la sortie réelle des commandes au fur et à mesure.

  record_demo.py SORTIE.webm JOURNAL.txt      (Playwright et Chromium sur l'hôte, puis `playwright install ffmpeg`)
"""
import datetime as dt
import html
import json
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright

OUT, LOG = Path(sys.argv[1]), Path(sys.argv[2])
W, H, TOP, K = 1600, 1000, 770, .86
PAGE = f"""<!doctype html><meta charset=utf-8><style>
@font-face{{font-family:Titre;src:url(/static/vendor/instrument-serif.woff2)}}@font-face{{font-family:Texte;src:url(/static/vendor/manrope.woff2);font-weight:200 800}}
*{{box-sizing:border-box}}body{{margin:0;background:#0d0806;font-family:Texte,Arial,sans-serif;overflow:hidden}}
iframe{{border:0;width:{W / K:.0f}px;height:{TOP / K:.0f}px;transform:scale({K});transform-origin:0 0}}
#bas{{position:absolute;top:{TOP}px;left:0;width:{W}px;height:{H - TOP}px;display:grid;grid-template-columns:640px 1fr;background:#0d0806;border-top:1px solid #f6efe2}}
#dire{{padding:16px 28px;color:#f6efe2;font-size:20px;line-height:1.4}}#dire b{{display:block;font:400 42px/1.1 Titre,serif;margin-bottom:8px}}
#term{{margin:14px 18px 14px 0;padding:8px 16px;background:#1a1310;color:#f6efe2;font:15px/1.37 'DejaVu Sans Mono',monospace;white-space:pre-wrap;overflow:hidden;display:flex;flex-direction:column;justify-content:flex-end}}
</style><iframe id=f src="http://localhost:18000/#entree"></iframe><div id=bas><div id=dire></div><div id=term></div></div>"""
t0, log = time.time(), []

# La démonstration s'ouvre sur une situation calme : aucun incident ouvert, aucune alerte grave dans la dernière heure affichée.
# Les alertes moyennes déjà terminées sont tolérées, et commentées à l'écran.
recent = json.load(urllib.request.urlopen("http://localhost:18000/api/alerts?hours=1"))
if any(x["open"] or x["severity"] != "moyenne" for x in recent):
    raise SystemExit(f"{len(recent)} alertes dans la dernière heure, la dernière à {max(x['last_event'] for x in recent)[:19]} UTC : attendre une heure")


def month_end() -> bool:
    """Le générateur simule plus de paiements en fin de mois : la courbe passe alors au-dessus de la bande sans attaque."""
    c = [x for x in json.load(urllib.request.urlopen("http://localhost:18000/api/live"))["curve"][:-1] if x["events"] is not None and x["high"]]
    return sum(x["events"] > x["high"] for x in c) > len(c) / 2


def note(s: str) -> None:
    line = f"[{time.time() - t0:6.1f} s] {s}"
    log.append(line)
    print(line, flush=True)


with sync_playwright() as p:
    b = p.chromium.launch(executable_path="/usr/bin/chromium")
    tmp = OUT.parent / "video_brute"
    ctx = b.new_context(viewport={"width": W, "height": H}, record_video_dir=str(tmp), record_video_size={"width": W, "height": H})
    page = ctx.new_page()
    # Même origine que le tableau de bord : un cadre d'une autre origine n'aurait pas accès au stockage du navigateur.
    page.route("**/_demo", lambda r: r.fulfill(body=PAGE, content_type="text/html"))
    page.goto("http://localhost:18000/_demo")
    fr = page.query_selector("#f").content_frame()
    lines: list[str] = []

    def say(when: str, text: str, wait: float) -> None:
        note(f"{when} : {text}")
        page.evaluate("([a,b])=>{dire.innerHTML='<b>'+a+'</b>'+b}", [html.escape(when), html.escape(text)])
        page.wait_for_timeout(int(wait * 1000))

    def term() -> None:
        page.evaluate("t=>{term.textContent=t}", "\n".join(lines[-9:]))

    def run(cmd: str, keep=lambda l: True):
        lines.append("$ " + cmd)
        note("$ " + cmd)
        term()
        pr = subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        buf: list[str] = []
        threading.Thread(target=lambda: [buf.append(l.rstrip()) for l in pr.stdout], daemon=True).start()
        seen = 0

        def pump(limit: float, until=lambda: False) -> bool:
            nonlocal seen
            end = time.time() + limit
            while time.time() < end:
                new = [l for l in buf[seen:] if l.strip() and keep(l)]
                seen = len(buf)
                if new:
                    for l in new:
                        note("  " + l)
                    lines.extend(new)
                    term()
                if until() or (pr.poll() is not None and seen == len(buf)):
                    return True
                page.wait_for_timeout(250)
            return False
        return pump

    def film(a: float, b: float, seconds: float) -> None:
        """Fait défiler la page d'accueil de la seconde a à la seconde b du film, à vitesse constante."""
        fr.evaluate("""([a,b,ms])=>new Promise(end=>{const k=document.querySelector('.track').offsetHeight,H=innerHeight,y=t=>H*.12+t/30*(k-1.12*H),t0=performance.now();
            const go=n=>{const u=Math.min(1,(n-t0)/ms);scrollTo(0,a+b?y(a+(b-a)*u):0);u<1?requestAnimationFrame(go):end()};requestAnimationFrame(go)})""", [a, b, seconds * 1000])

    page.wait_for_timeout(1500)
    say("Sentinel Lake", "Démonstration réelle sur des données simulées : aucune attaque n'a lieu, ce sont des lignes de journal.", 7)
    say("ChimouPay", "L'entreprise fictive que la plateforme surveille. On entre dans son écran, jusqu'à ses journaux.", 1.5)
    fr.click(".enter", position={"x": 700, "y": 560})
    page.wait_for_timeout(9000)
    for name, text, de, vers in (("La minute", "Chaque colonne est une minute. En clair, celles d'une attaque.", 0, 7.4),
                             ("L'heure", "La ligne en pointillé est la normale de ce créneau.", 7.4, 12.6),
                             ("La journée", "Le batch apprend ce rythme sur 60 jours d'historique.", 12.6, 18),
                             ("La semaine", "Chaque jour de la semaine a sa propre normale.", 18, 23),
                             ("Soixante jours", "90 attaques cachées dans l'historique, 89 retrouvées par la plateforme.", 23, 28.6)):
        say(name, text, 0)
        film(de, vers, 5.5)
        page.wait_for_timeout(1200)
    fr.evaluate("scrollTo({top:document.documentElement.scrollHeight,behavior:'smooth'})")
    say("Du passé au présent", "La même page donne l'état en ce moment. On ouvre le tableau de bord.", 5)
    fr.click(".go .pill")
    page.wait_for_timeout(2500)
    note("en-tête du tableau de bord : " + fr.inner_text("#situation .txt"))
    if month_end():
        say("La normale et le présent", "La bande est la normale apprise sur 60 jours. La courbe la dépasse : c'est la fin du mois, avec plus de paiements.", 11)
        say("Plus de trafic n'est pas une attaque", "Les erreurs restent rares sur l'ensemble : aucun incident n'est en cours.", 9)
    else:
        say("La situation normale", "La bande est la normale apprise par le batch sur 60 jours. La courbe est le présent.", 12)
    if recent:
        say("Les alertes moyennes", f"{len(recent)} dans la dernière heure, déjà terminées. Sur des minutes de quelques événements, la règle se trompe parfois.", 9)
    say("La frontière", "À gauche de la ligne, l'API lit la vue batch. À droite, la vue speed.", 10)
    page.evaluate("dire.innerHTML='<b>L’attaque</b>Un credential stuffing est lancé : des identifiants volés, essayés depuis des dizaines d’adresses.'")
    start = dt.datetime.now(dt.timezone.utc)
    pump = run("make attack SCENARIO=credential_stuffing DUREE=60", lambda l: not l.startswith("docker"))
    found = {}

    def alerted() -> bool:
        a = fr.evaluate("fetch('/api/alerts?hours=1&rule=credential_stuffing').then(r=>r.json())")
        hit = [x for x in a if (x["first_detected_at"] or "") >= start.isoformat()[:19]]   # la minute peut contenir des échecs antérieurs
        if hit:
            found.update(hit[0])
        return bool(hit)
    ok = pump(40, alerted)
    if not found:
        raise SystemExit("aucune alerte : la démonstration a échoué")
    delay = (dt.datetime.now(dt.timezone.utc) - start).total_seconds()
    note(f"alerte affichée {delay:.1f} s après le lancement de la commande : {found['explication']}")
    say("L'alerte", f"Elle est là {delay:.0f} secondes après le lancement. Aucune adresse n'est suspecte seule : c'est l'ensemble qui dépasse la normale.", 14)
    pump(50)
    page.screenshot(path=str(OUT.parent / "_demo_attaque.png"))
    say("La courbe", "Le trafic monte d'un coup, et cette fois les erreurs montent avec lui.", 7)
    fr.click("#t-alertes")
    say("L'explication", "Chaque alerte dit ce qui a été vu, ce qui était attendu, et la règle qui a déclenché.", 9)
    fr.select_option("#f-rule", "credential_stuffing")
    say("Le filtre", "Une technique à la fois : les fenêtres successives d'une attaque font un seul incident.", 7)
    fr.select_option("#f-rule", "")
    fr.click("#t-historique")
    say("L'historique", "Le batch fournit tout, sauf la toute fin de la courbe : la tendance, le rythme de la semaine, les sources les plus risquées.", 8)
    for y in (350, 700):
        fr.evaluate(f"window.scrollTo({{top:{y},behavior:'smooth'}})")
        page.wait_for_timeout(5000)
    say("Le voyage dans le temps", "Une mise à jour sans filtre efface la gravité des attaques. Iceberg garde la version d'avant.", 2)
    lines.clear()
    pump = run("make voyage", lambda l: l.startswith((">>", "   ")))
    pump(120)
    page.wait_for_timeout(9000)
    fr.evaluate("window.scrollTo(0,0)")
    fr.click("#t-plateforme")
    say("La plateforme", "Délai des jobs, âge du dernier batch, contrôles de qualité : l'outil sait dire quand il ne surveille plus.", 14)
    note("fin")
    video = page.video
    ctx.close()
    Path(video.path()).replace(OUT)
    b.close()
LOG.write_text("\n".join(log) + "\n")
