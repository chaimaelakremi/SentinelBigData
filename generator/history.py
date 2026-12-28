"""Historique batch : N jours de journaux bruts, déterministes pour (graine, fin, durée, échelle).

Sorties dans data/ :
  raw/<source>/dt=<jour de réception>/<source>.<ext>            fichier du jour
  raw/<source>/dt=<jour de réception>/<source>-retards-<jour>.<ext>   événements arrivés en retard
  ground_truth/attacks.jsonl, events.csv, defects.json, manifest.json (jamais lus par la détection)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import shutil
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

from . import defects
from .attacks import SCENARIOS, Attack, events_between, plan
from .model import SOURCES, UTC, NormalTraffic, epoch_ms, iso
from .serialize import raw_line

EXT = {"web_access": "log", "auth_events": "jsonl", "network_flows": "csv"}
DAY_MS = 86_400_000


def attack_schedule(seed: int, start: dt.datetime, end: dt.datetime, per_scenario: int) -> list[Attack]:
    rng = np.random.default_rng([seed, 777])
    total_min = int((end - start).total_seconds() // 60)
    out = []
    for scenario in SCENARIOS:
        # Réparties sur toute la période (stratification) pour que l'apprentissage et le test en contiennent.
        for k in range(per_scenario):
            lo, hi = total_min * k // per_scenario, total_min * (k + 1) // per_scenario
            when = start + dt.timedelta(minutes=int(rng.integers(lo, max(lo + 1, hi - 60))))
            a = plan(rng, scenario, when, f"H-{scenario}-{k + 1:02d}")
            a.end_ms = min(a.end_ms, epoch_ms(end))
            out.append(a)
    return out


def build_day(args: tuple) -> dict:
    root, day_idx, seed, scale, start, end, attacks = args
    day = start + dt.timedelta(days=day_idx)
    rng = np.random.default_rng([seed, day_idx])
    traffic, events = NormalTraffic(rng, scale), {s: [] for s in SOURCES}
    stop = min(day + dt.timedelta(days=1), end)
    t = day
    while t < stop:
        for s, evs in traffic.interval(t, 60).items():
            events[s].extend(evs)
        t += dt.timedelta(minutes=1)
    truth, counts = [], {}
    for a in attacks:
        a.events = 0
        for e in events_between(rng, a, epoch_ms(day), epoch_ms(stop)):
            events[e["source_type"]].append(e)
            truth.append((e["event_id"], a.attack_id, a.scenario, e["event_time"]))
        counts[a.attack_id] = a.events
    end_ms, stats = epoch_ms(end), {}
    for source in SOURCES:
        rows = sorted(events[source], key=lambda e: e["event_time"])
        # Rien n'est reçu après la fin de l'historique.
        rows = [e for e in rows if e["ingest_time"] < end_ms]
        kinds = defects.draw(rng, len(rows))
        files: dict[int, list[str]] = {}
        st = {"events": len(rows), "lines": 0, **{k: 0 for k in defects.NAMES}}
        for e, k in zip(rows, kinds):
            name = defects.NAMES[k] if k < len(defects.NAMES) else None
            if name == "retard":
                late = e["event_time"] + int(rng.integers(15 * 60_000, 30 * 3_600_000))
                if late < end_ms:
                    e["ingest_time"] = late
                else:
                    name = None
            elif name:
                defects.alter(rng, e, name)
            line = raw_line(e)
            if name == "malformee":
                line = defects.truncate(rng, line)
            if name:
                st[name] += 1
            recv = e["ingest_time"] // DAY_MS
            files.setdefault(recv, []).append(line)
            if name == "doublon":     # même ligne écrite deux fois, parfois dans le fichier du lendemain
                other = recv + 1 if rng.random() < .3 and (recv + 1) * DAY_MS < end_ms else recv
                files.setdefault(other, []).append(line)
        own = epoch_ms(day) // DAY_MS
        for recv, lines in files.items():
            st["lines"] += len(lines)
            d = dt.datetime.fromtimestamp(recv * 86400, UTC).date()
            folder = Path(root) / "raw" / source / f"dt={d}"
            folder.mkdir(parents=True, exist_ok=True)
            suffix = "" if recv == own else f"-retards-{day.date()}"
            (folder / f"{source}{suffix}.{EXT[source]}").write_text("\n".join(lines) + "\n", encoding="utf8")
        stats[source] = st
    return {"day": str(day.date()), "stats": stats, "truth": truth, "attack_events": counts}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", default="data")
    p.add_argument("--days", type=int, default=60)
    p.add_argument("--seed", type=int, default=20262027)
    p.add_argument("--scale", type=float, default=1.0)
    p.add_argument("--end", help="fin de l'historique, ISO UTC ; par défaut l'heure ronde courante")
    p.add_argument("--attacks", type=int, default=15, help="attaques par scénario")
    p.add_argument("--workers", type=int, default=8)
    a = p.parse_args()
    end = (dt.datetime.fromisoformat(a.end).replace(tzinfo=UTC) if a.end
           else dt.datetime.now(UTC).replace(minute=0, second=0, microsecond=0))
    start = end.replace(hour=0, minute=0) - dt.timedelta(days=a.days)
    root, t0 = Path(a.out), time.time()
    for d in ("raw", "ground_truth"):
        shutil.rmtree(root / d, ignore_errors=True)
    (root / "ground_truth").mkdir(parents=True)
    attacks = attack_schedule(a.seed, start, end, a.attacks)
    n_days = a.days + (1 if end > end.replace(hour=0) else 0)
    jobs = [(str(root), i, a.seed, a.scale, start, end, attacks) for i in range(n_days)]
    totals = {s: {"events": 0, "lines": 0, **{k: 0 for k in defects.NAMES}} for s in SOURCES}
    counts: dict[str, int] = {}
    with ProcessPoolExecutor(a.workers) as pool, open(root / "ground_truth/events.csv", "w") as truth:
        truth.write("event_id,attack_id,scenario,event_time_ms\n")
        for r in pool.map(build_day, jobs):
            truth.writelines(f"{i},{k},{s},{t}\n" for i, k, s, t in r["truth"])
            for s in SOURCES:
                for k, v in r["stats"][s].items():
                    totals[s][k] += v
            for k, v in r["attack_events"].items():
                counts[k] = counts.get(k, 0) + v
    with open(root / "ground_truth/attacks.jsonl", "w") as f:
        for x in attacks:
            x.events = counts.get(x.attack_id, 0)
            f.write(json.dumps(x.record()) + "\n")
    files = [q for q in (root / "raw").rglob("*") if q.is_file() and q.parent.name.startswith("dt=")]
    manifest = {"seed": a.seed, "days": a.days, "scale": a.scale, "start": iso(epoch_ms(start)),
                "end": iso(epoch_ms(end)), "files": len(files), "bytes": sum(q.stat().st_size for q in files),
                "bytes_by_source": {s: sum(q.stat().st_size for q in files if q.parts[-3] == s) for s in SOURCES},
                "totals": totals, "attacks": len(attacks), "attack_events": sum(counts.values()),
                "defect_rates": defects.RATES, "generation_seconds": round(time.time() - t0, 1)}
    (root / "ground_truth/manifest.json").write_text(json.dumps(manifest, indent=2))
    # Déposé avec les fichiers bruts : dit au batch jusqu'où le lot est complet.
    (root / "raw/complete_until.txt").write_text(iso(epoch_ms(end)) + "\n")
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
