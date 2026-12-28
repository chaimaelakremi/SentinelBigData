"""Débit soutenable : charge constante sur des topics séparés (préfixe bench-). load.py DEBIT SECONDES

Un processus par tranche de 8 000 événements par seconde, pour que la limite mesurée soit celle du job et non celle de Python.
Chaque processus réutilise une réserve de 40 000 événements, avec un identifiant et une date neufs à chaque envoi.
"""
import datetime as dt
import json
import multiprocessing as mp
import sys
import time

import numpy as np

sys.path.insert(0, "/app")
from generator.live import make_producer, send  # noqa: E402
from generator.model import UTC, NormalTraffic, epoch_ms  # noqa: E402

PER_PROCESS, POOL = 8000, 40000


def worker(k: int, rate: float, secs: int, ready, out) -> None:
    base = dt.datetime.now(UTC).replace(hour=14, minute=0, second=0, microsecond=0)
    t = NormalTraffic(np.random.default_rng(1 + k), POOL / 80)
    pool = [e for evs in t.interval(base, 60).values() for e in evs]
    np.random.default_rng(100 + k).shuffle(pool)
    p = make_producer(**{"queue.buffering.max.messages": 100000})
    ready.wait()                     # tous les processus démarrent ensemble
    sent, start = 0, time.time()
    run = f"{k}{int(start) % 100000:05d}"
    while (el := time.time() - start) < secs:
        for _ in range(int(el * rate) - sent):
            now = epoch_ms(dt.datetime.now(UTC))
            send(p, {**pool[sent % len(pool)], "event_id": f"b{run}{sent:09d}", "event_time": now, "ingest_time": now}, prefix="bench-")
            sent += 1
            if sent % 1000 == 0:
                p.poll(0)
        p.poll(0)
        time.sleep(.01)
    p.flush(30)
    out.put((sent, time.time() - start))


if __name__ == "__main__":
    rate, secs = int(sys.argv[1]), int(sys.argv[2])
    n = -(-rate // PER_PROCESS)
    ready, out = mp.Barrier(n), mp.Queue()
    ps = [mp.Process(target=worker, args=(k, rate / n, secs, ready, out)) for k in range(n)]
    for p in ps:
        p.start()
    res = [out.get(timeout=secs + 90) for _ in ps]
    for p in ps:
        p.join()
    sent = sum(r[0] for r in res)
    print(json.dumps({"debit_vise": rate, "debit_reel": round(sent / max(r[1] for r in res)), "envoyes": sent, "processus": n}))
