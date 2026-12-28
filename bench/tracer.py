"""Événements numérotés, sur un service à part pour être comptés exactement. tracer.py envoyer TAG SECONDES DEBIT | lire TAG"""
import datetime as dt
import json
import sys
import time

sys.path.insert(0, "/app")
from confluent_kafka import Producer  # noqa: E402,F401
from generator.live import make_producer, send  # noqa: E402
from generator.model import epoch_ms  # noqa: E402
from serving.api.store import Store  # noqa: E402

U = dt.timezone.utc
mode, tag = sys.argv[1], sys.argv[2].lower()
if mode == "envoyer":
    secs, rate = int(sys.argv[3]), int(sys.argv[4])
    p, n, bad = make_producer(**{"message.timeout.ms": 120000}), secs * rate, []
    for i in range(n):
        ms = epoch_ms(dt.datetime.now(U))
        e = dict(event_id=f"t{tag}{i:06d}", event_time=ms, ingest_time=ms, source_type="auth_events", service=f"traceur-{tag}", asset_id="authentification-01",
                 src_ip=f"198.18.99.{i % 200 + 1}", account=None, result="success", auth_method="token", user_agent=tag, country="TN")
        send(p, e)
        p.poll(0)
        time.sleep(1 / rate)
    left = p.flush(90)
    print(json.dumps({"envoyes": n - left, "non_livres": left}))
else:
    t = dt.datetime.now(U)
    rows = Store().minutes("speed", [f"traceur-{tag}"], (t - dt.timedelta(hours=1), t + dt.timedelta(minutes=2)))
    print(json.dumps({"speed": sum(r["events"] for r in rows)}))
