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
*{{box-sizing:border-box}}body{{margin:0;background:#12161d;font-family:Lato,Inter,Arial,sans-serif;overflow:hidden}}
iframe{{border:0;width:{W / K:.0f}px;height:{TOP / K:.0f}px;transform:scale({K});transform-origin:0 0}}
#bas{{position:absolute;top:{TOP}px;left:0;width:{W}px;height:{H - TOP}px;display:grid;grid-template-columns:640px 1fr;background:#12161d;border-top:2px solid #2b3340}}
#dire{{padding:20px 28px;color:#fff;font-size:23px;line-height:1.35}}#dire b{{display:block;color:#7fb4f5;font-size:16px;margin-bottom:8px}}
#term{{margin:14px 18px 14px 0;padding:8px 16px;background:#0b0e13;border-radius:6px;color:#d6dbe3;font:15px/1.37 'DejaVu Sans Mono',monospace;white-space:pre-wrap;overflow:hidden;display:flex;flex-direction:column;justify-content:flex-end}}
</style><iframe id=f src="http://localhost:18000/#direct"></iframe><div id=bas><div id=dire></div><div id=term></div></div>"""
t0, log = time.time(), []

# La démonstration s'ouvre sur une situation calme : la vue Direct montre la dernière heure, une attaque récente y serait encore.
recent = json.load(urllib.request.urlopen("http://localhost:18000/api/alerts?hours=1"))
if recent:
    raise SystemExit(f"{len(recent)} incidents dans la dernière heure, le dernier à {max(x['last_event'] for x in recent)[:19]} UTC : attendre une heure")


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

    say("Sentinel Lake", "Démonstration réelle sur des données simulées : aucune attaque n'a lieu, ce sont des lignes de journal.", 8)
    note("en-tête du tableau de bord : " + fr.inner_text("#situation .txt"))
    say("La situation normale", "La bande claire est la normale apprise par le batch sur 60 jours. La courbe est le présent.", 12)
    say("La frontière", "À gauche de la ligne, l'API lit la vue batch. À droite, la vue speed.", 10)
    page.evaluate("dire.innerHTML='<b>L’attaque</b>Un credential stuffing est lancé : des identifiants volés, essayés depuis des dizaines d’adresses.'")
    start = dt.datetime.now(dt.timezone.utc)
    pump = run("make attack SCENARIO=credential_stuffing DUREE=60", lambda l: not l.startswith("docker"))
    found = {}

    def alerted() -> bool:
        a = fr.evaluate("fetch('/api/alerts?hours=1&rule=credential_stuffing').then(r=>r.json())")
        hit = [x for x in a if x["first_detected_at"] and x["first_event"] >= start.isoformat()[:19]]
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
    say("La courbe", "Le trafic est sorti de la bande du normal.", 7)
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
