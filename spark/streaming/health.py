"""Publie l'avancement des requêtes (débit, retard, latence) dans Cassandra."""
from __future__ import annotations

import datetime as dt
import json
import threading
import time

from common.cassandra_io import connect
from common.session import log


def lag_of(progress: dict) -> int:
    """Messages présents dans Kafka mais pas encore lus à la fin du micro-lot."""
    total = 0
    for s in progress.get("sources", []):
        end, latest = s.get("endOffset"), s.get("latestOffset")
        end = json.loads(end) if isinstance(end, str) else end
        latest = json.loads(latest) if isinstance(latest, str) else latest
        if not (isinstance(end, dict) and isinstance(latest, dict)):
            continue
        for topic, parts in latest.items():
            total += sum(max(0, int(v) - int(end.get(topic, {}).get(p, 0))) for p, v in parts.items())
    return total


class HealthReporter(threading.Thread):
    def __init__(self, queries, period: float = 2.0):
        super().__init__(daemon=True)
        self.queries, self.period, self.seen, self.session = queries, period, {}, None

    def run(self) -> None:
        while True:
            time.sleep(self.period)
            try:
                self.session = self.session or connect()
                for q in self.queries:
                    self.report(q)
            except Exception as e:  # noqa: BLE001 - l'observation ne doit jamais arrêter le traitement
                log("sante_non_publiee", erreur=str(e)[:200])
                self.session = None

    def report(self, q) -> None:
        # recentProgress et non lastProgress : entre deux passages, plusieurs micro-lots ont pu se terminer.
        for p in q.recentProgress:
            if p["batchId"] > self.seen.get(q.name, -1):
                self.seen[q.name] = p["batchId"]
                self.publish(q, p)

    def publish(self, q, p: dict) -> None:
        ms = p.get("durationMs", {}).get("triggerExecution", 0)
        now = dt.datetime.fromisoformat(p["timestamp"].replace("Z", "+00:00")) + dt.timedelta(milliseconds=ms)
        wait = ((p.get("observedMetrics") or {}).get("attente") or {})
        wait = wait.get("p") if isinstance(wait, dict) else (wait["p"] if wait else None)
        # Attente avant le micro-lot + durée du micro-lot = délai entre l'émission et l'écriture.
        lat = [float(w) + ms for w in wait] if wait else [None] * 3
        self.session.execute(
            "INSERT INTO stream_health (job, day, ts, batch_id, input_rows, rows_per_second, batch_ms, lag, latency_p50, "
            "latency_p95, latency_p99) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
            (q.name, now.date(), now, p["batchId"], int(p["numInputRows"]), float(p.get("inputRowsPerSecond") or 0), ms,
             lag_of(p), *lat))
