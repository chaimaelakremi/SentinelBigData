"""Captures réelles du tableau de bord. capture.py SORTIE vue[:theme] ...   HEURES=1 limite la vue Alertes à la dernière heure."""
import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

out, base = Path(sys.argv[1]), os.environ.get("URL", "http://localhost:18000")
out.mkdir(parents=True, exist_ok=True)
w, h = map(int, os.environ.get("SIZE", "1600x1000").split("x"))
with sync_playwright() as p:
    b = p.chromium.launch(executable_path=os.environ.get("CHROME", "/usr/bin/chromium"))
    for spec in sys.argv[2:]:
        view, _, theme = spec.partition(":")
        page = b.new_page(viewport={"width": w, "height": h}, device_scale_factor=float(os.environ.get("SCALE", "1.5")))
        errs = []
        page.on("console", lambda m: errs.append(m.text) if m.type == "error" else None)
        page.on("pageerror", lambda e: errs.append(str(e)))
        if theme == "dark":
            page.add_init_script("localStorage.theme='dark'")
        page.goto(f"{base}/#{view}")
        page.wait_for_timeout(4500)
        if view in ("entree", "accueil"):   # des pages animées : l'écran d'ouverture suffit
            page.screenshot(path=out / f"{view}.png")
            print(view, "erreurs", errs)
            page.close()
            continue
        if view == "alertes" and os.environ.get("HEURES"):
            page.select_option("#f-hours", os.environ["HEURES"])
            page.wait_for_timeout(1500)
        # La capture s'arrête sous le dernier panneau, sans le fond vide d'une page courte.
        bottom = page.evaluate("Math.max(...[...document.querySelectorAll('.panel')].filter(e => e.offsetParent).map(e => e.getBoundingClientRect().bottom + scrollY))")
        page.screenshot(path=out / f"{view}{'-sombre' if theme else ''}{os.environ.get('TAG','')}.png", full_page=True,
                        clip={"x": 0, "y": 0, "width": w, "height": bottom + 24})
        print(view, theme, "largeur de page", page.evaluate("document.documentElement.scrollWidth"), "erreurs", errs)
        page.close()
    b.close()
