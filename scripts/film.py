"""Prépare serving/dashboard/film.json, les données du film de la page d'accueil. Tout vient de data/raw et data/ground_truth.

  python3 scripts/film.py        (après make seed ; Python 3 seul, environ 20 s)

minutes : nombre d'événements de chaque minute, 61 dates à la suite, deux octets par minute, en base64.
lignes  : les vraies lignes de connexion de la minute la plus chargée d'un credential stuffing, ouverture du film.
"""
import array
import base64
import collections
import datetime as dt
import glob
import json
import re
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
UTC, MOIS = dt.timezone.utc, {m: i + 1 for i, m in enumerate("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split())}
WEB = re.compile(r"\[(\d\d)/(\w{3})/(\d{4}):(\d\d):(\d\d):\d\d [^\]]*\].*? req_id=(\S+)")
ISO = re.compile(r'(\w{17})"?,(?:"event_time":)?"?(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d)')


def lire(path: str) -> dict:
    """Identifiant d'événement -> minute, pour écarter les doublons comme le fait Silver."""
    out, web = {}, path.endswith(".log")
    for line in open(path, encoding="utf-8", errors="replace"):
        m = (WEB if web else ISO).search(line)
        if not m:
            continue
        try:
            if web:
                j, mo, a, h, mi, i = m.groups()
                t = dt.datetime(int(a), MOIS[mo], int(j), int(h), int(mi), tzinfo=UTC)
            else:
                i, *v = m.groups()
                t = dt.datetime(*map(int, v), tzinfo=UTC)
        except (ValueError, KeyError):
            continue
        out[i] = int(t.timestamp()) // 60
    return out


def main() -> None:
    files = [f for f in glob.glob(str(ROOT / "data/raw/*/dt=*/*")) if Path(f).suffix in {".log", ".jsonl", ".csv"}]
    vus: dict = {}
    with ProcessPoolExecutor(6) as ex:
        for d in ex.map(lire, files, chunksize=8):
            vus.update(d)
    par_minute = collections.Counter(vus.values())
    attaques = [json.loads(x) for x in open(ROOT / "data/ground_truth/attacks.jsonl")]
    manquees = {m["id"] for s in json.load(open(ROOT / "evidence/detection/evaluation.json"))["regles_historique_complet"]["par_scenario"].values()
                for m in s.get("manquees", [])}
    # Heure de Tunis, UTC+1 toute l'année : un jour du film commence à minuit pour MedinaPay.
    debut = min(a for a in par_minute if par_minute[a] > 5)
    j0 = (debut + 60) // 1440 * 1440 - 60
    n = 61 * 1440
    minutes = array.array("H", (par_minute.get(j0 + i, 0) for i in range(n)))
    stuff = [a for a in attaques if a["scenario"] == "credential_stuffing"]
    m_star = max((m for a in stuff for m in range(a["start_ms"] // 60000, a["end_ms"] // 60000 + 1)), key=lambda m: par_minute[m])
    jour = dt.datetime.fromtimestamp(m_star * 60, UTC)
    lignes = {}
    for f in glob.glob(str(ROOT / f"data/raw/auth_events/dt={jour:%Y-%m-%d}/*.jsonl")):
        for x in open(f, encoding="utf-8", errors="replace"):
            try:
                e = json.loads(x)
            except ValueError:
                continue
            if str(e.get("event_time", "")).startswith(f"{jour:%Y-%m-%dT%H:%M}"):
                h = f"{(int(e['event_time'][11:13]) + 1) % 24:02d}"   # heure de Tunis, comme partout à l'écran
                lignes[e.get("event_id")] = [h + e["event_time"][13:23], e.get("src_ip"), e.get("account"), e.get("result"), e.get("auth_method"), e.get("user_agent")]
    out = {"debut_ms": j0 * 60000, "jours": 61, "evenements": len(vus), "minutes": base64.b64encode(minutes.tobytes()).decode(),
           "minute": m_star - j0, "minute_evenements": par_minute[m_star],
           "lignes": sorted(lignes.values()),
           "attaques": [[a["start_ms"] // 60000 - j0, max(1, (a["end_ms"] - a["start_ms"]) // 60000), a["scenario"], a["attack_id"] not in manquees] for a in attaques]}
    p = ROOT / "serving/dashboard/film.json"
    p.write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(p.stat().st_size, "octets ;", {k: v for k, v in out.items() if k not in ("minutes", "lignes", "attaques")}, len(lignes), "lignes ;",
          "maximum", max(par_minute.values()), "; jours non vides", sum(any(minutes[d * 1440:(d + 1) * 1440]) for d in range(61)), "; début", jour)


if __name__ == "__main__":
    main()
