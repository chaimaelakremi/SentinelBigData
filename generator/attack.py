"""Déclenche une attaque simulée dans le flux. Uniquement des messages texte envoyés à Kafka.

Usage : python -m generator.attack force_brute [--duration 120] [--rate 60] [--seed 7]
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import time
from pathlib import Path

import numpy as np

from .attacks import SCENARIOS, events_between, plan
from .live import make_producer, send
from .model import UTC, epoch_ms, iso

DEFAULT_RATE = {"force_brute": 60, "credential_stuffing": 150, "scan_ports": 120, "balayage_web": 90, "exfiltration": 12,
                "attaque_lente": .5}


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    a.add_argument("scenario", choices=SCENARIOS)
    a.add_argument("--duration", type=float, default=120, help="secondes")
    a.add_argument("--rate", type=float, help="événements par minute")
    a.add_argument("--seed", type=int)
    args = a.parse_args()
    rng, p = np.random.default_rng(args.seed), make_producer()
    start = dt.datetime.now(UTC)
    atk = plan(rng, args.scenario, start, f"L-{args.scenario}-{start:%Y%m%dT%H%M%S}", args.duration,
               args.rate or DEFAULT_RATE[args.scenario])
    if args.scenario == "exfiltration":
        atk.params["mb_per_flow"] = max(atk.params["mb_per_flow"], 15)
    print(f"Attaque simulée {atk.attack_id}\n  scénario : {atk.scenario}\n  source   : {atk.src_ips[0]}"
          f"{f' (+{len(atk.src_ips) - 1} autres)' if len(atk.src_ips) > 1 else ''}\n  cible    : {atk.target}\n"
          f"  début    : {iso(atk.start_ms)}   durée : {args.duration:.0f} s   débit : {atk.rate_per_min}/min", flush=True)
    cursor = atk.start_ms
    ids = []
    while cursor < atk.end_ms:
        now = min(epoch_ms(dt.datetime.now(UTC)), atk.end_ms)
        for e in events_between(rng, atk, cursor, now):
            e["ingest_time"] = max(e["event_time"], epoch_ms(dt.datetime.now(UTC)))
            ids.append(e["event_id"])
            send(p, e)
        p.poll(0)
        cursor = max(cursor, now)
        time.sleep(.2)
    p.flush(20)
    truth = Path("data/ground_truth")
    truth.mkdir(parents=True, exist_ok=True)
    with open(truth / "live_attacks.jsonl", "a") as f:
        f.write(json.dumps(atk.record()) + "\n")
    print(f"Terminé : {atk.events} événements envoyés.")


if __name__ == "__main__":
    main()
