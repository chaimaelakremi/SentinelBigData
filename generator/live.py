"""Flux temps réel : trafic normal vers Kafka, seconde par seconde, avec rattrapage au démarrage.

Usage : python -m generator.live [--rate 1.0] [--no-catch-up]
"""
from __future__ import annotations

import argparse
import datetime as dt
import heapq
import json
import os
import signal
import time
from pathlib import Path

import numpy as np
from confluent_kafka import Producer

from . import defects
from .model import SOURCES, TOPICS, UTC, NormalTraffic, epoch_ms
from .serialize import kafka_value

STATE = Path("data/live_state.json")
# Taux propres au direct : peu de défauts, mais des retards supérieurs au watermark de 10 minutes.
P_BAD, P_LATE, P_DUP = .002, .004, .005


def make_producer(**extra) -> Producer:
    return Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"), "acks": "all",
                     "enable.idempotence": True, "compression.type": "lz4", "linger.ms": 20,
                     "client.id": "sentinel-producer", **extra})


def send(p: Producer, e: dict, value: bytes | None = None, prefix: str = "") -> None:
    """La clé est l'adresse source : tous les événements d'une source arrivent dans l'ordre sur une partition."""
    while True:
        try:
            p.produce(prefix + TOPICS[e["source_type"]], key=(e["src_ip"] or "inconnue").encode(), value=value or kafka_value(e))
            return
        except BufferError:
            p.poll(.1)


def log(event: str, **f) -> None:
    print(json.dumps({"ts": dt.datetime.now(UTC).isoformat(timespec="seconds"), "event": event, **f}), flush=True)


def catch_up_start(max_hours: float) -> dt.datetime | None:
    """Reprend là où le flux précédent, ou à défaut l'historique, s'est arrêté."""
    if STATE.exists():
        last = json.loads(STATE.read_text())["until_ms"]
        start = dt.datetime.fromtimestamp(last / 1000, UTC)
    else:
        try:
            start = dt.datetime.fromisoformat(Path("data/raw/complete_until.txt").read_text().strip().replace("Z", "+00:00"))
        except FileNotFoundError:
            return None
    gap = (dt.datetime.now(UTC) - start).total_seconds() / 3600
    return start if 0 < gap <= max_hours else None


def main() -> None:
    a = argparse.ArgumentParser(description=__doc__)
    a.add_argument("--rate", type=float, default=1.0)
    a.add_argument("--no-catch-up", action="store_true")
    a.add_argument("--max-catch-up-hours", type=float, default=12)
    args = a.parse_args()
    rng = np.random.default_rng()
    traffic, p = NormalTraffic(rng, args.rate), make_producer()
    late: list[tuple[int, int, dict]] = []
    running, sent, errors = True, 0, 0

    def stop(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    def emit(evs: list[dict], now_ms: int, live: bool) -> None:
        nonlocal sent
        for e in evs:
            r = rng.random()
            if r < P_BAD:
                send(p, e, defects.truncate(rng, kafka_value(e).decode()).encode())
            elif r < P_BAD + P_LATE and live:
                e["ingest_time"] = now_ms + int(rng.integers(12, 25)) * 60000
                heapq.heappush(late, (e["ingest_time"], id(e), e))
                continue
            else:
                send(p, e)
                if r > 1 - P_DUP:
                    send(p, e)
                    sent += 1
            sent += 1

    start = None if args.no_catch_up else catch_up_start(args.max_catch_up_hours)
    if start:
        log("rattrapage", depuis=start.isoformat())
        t = start
        while running and t < dt.datetime.now(UTC) - dt.timedelta(minutes=1):
            nxt = t.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
            batch = traffic.interval(t, (nxt - t).total_seconds())
            emit(sorted((e for s in SOURCES for e in batch[s]), key=lambda e: e["event_time"]), 0, False)
            t = nxt
            p.poll(0)
        p.flush(30)
        cursor = t
    else:
        cursor = dt.datetime.now(UTC).replace(microsecond=0)
    log("direct", depuis=cursor.isoformat(), debit=args.rate)
    report = time.time()
    while running:
        t_now, boundary = dt.datetime.now(UTC), cursor.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
        nxt = min(t_now, boundary)
        span = (nxt - cursor).total_seconds()
        # Une tranche ne franchit jamais une minute ; la dernière peut donc être plus courte qu'une demi-seconde.
        if span >= .5 or (t_now >= boundary and span > 0):
            now_ms = epoch_ms(nxt)
            batch = traffic.interval(cursor, span)
            evs = sorted((e for s in SOURCES for e in batch[s]), key=lambda e: e["event_time"])
            for e in evs:     # l'événement part maintenant : ingest_time est l'heure réelle d'émission
                e["ingest_time"] = max(e["event_time"], epoch_ms(dt.datetime.now(UTC)))
            emit(evs, now_ms, True)
            while late and late[0][0] <= now_ms:
                send(p, heapq.heappop(late)[2])
                sent += 1
            cursor = nxt
            STATE.write_text(json.dumps({"until_ms": now_ms}))
        p.poll(0)
        if time.time() - report > 30:
            log("envoi", total=sent, en_attente=len(p), retards_programmes=len(late))
            report = time.time()
        time.sleep(.25)
    for _, _, e in late:      # rien n'est perdu à l'arrêt
        send(p, e)
    p.flush(30)
    log("arret", total=sent)


if __name__ == "__main__":
    main()
