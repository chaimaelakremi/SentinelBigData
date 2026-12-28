"""Débit soutenable : charge constante par paliers sur des topics séparés (préfixe bench-). load.py DEBIT SECONDES"""
import datetime as dt
import json
import sys
import time

import numpy as np

sys.path.insert(0, "/app")
from generator.live import make_producer, send  # noqa: E402
from generator.model import UTC, NormalTraffic, epoch_ms  # noqa: E402

rate, secs = int(sys.argv[1]), int(sys.argv[2])
base = dt.datetime.now(UTC).replace(hour=14, minute=0, second=0, microsecond=0)
t = NormalTraffic(np.random.default_rng(1), rate * 60 / 80)
pool = [e for evs in t.interval(base, 60).values() for e in evs]
np.random.default_rng(2).shuffle(pool)
p, sent, start = make_producer(**{"queue.buffering.max.messages": 500000}), 0, time.time()
run = f"{int(start) % 100000:05d}"
while (el := time.time() - start) < secs:
    due = int(el * rate) - sent
    for _ in range(due):
        e = pool[sent % len(pool)]
        now = epoch_ms(dt.datetime.now(UTC))
        e = {**e, "event_id": f"b{run}{sent:09d}", "event_time": now, "ingest_time": now}
        send(p, e, prefix="bench-")
        sent += 1
    p.poll(0)
    time.sleep(.01)
p.flush(30)
print(json.dumps({"debit_vise": rate, "debit_reel": round(sent / (time.time() - start)), "envoyes": sent}))
